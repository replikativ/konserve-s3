(ns konserve-s3.conditional-delete-test
  "`k/dissoc` with `:expected-revision` against a server that evaluates `If-Match`
   on a DELETE. The MinIO of the other tests ignores the header, its successor
   Silo honours it since September 2026.

   Run with: docker-compose up -d (Silo on port 9002)"
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :refer [<!!]]
            [konserve.compliance-test :refer [conditional-write-compliance-test]]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.impl.storage-layout :as layout]
            [konserve.store :as store]
            [konserve-s3.core :as s3])
  (:import [java.util Date]
           [software.amazon.awssdk.services.s3.model S3Exception]))

(def silo-spec
  {:backend :s3
   :region "us-east-1"
   :bucket "konserve-test"
   :access-key "minioadmin"
   :secret "minioadmin"
   :path-style-access? true
   :endpoint-override {:protocol :http :hostname "localhost" :port 9002}
   :conditional-delete? true})

(def sync-opts {:sync? true})

(defn- with-store [f]
  (let [spec (assoc silo-spec :id (random-uuid))
        s (store/create-store spec sync-opts)]
    (try (f spec s)
         (finally (store/release-store spec s sync-opts)
                  (store/delete-store spec sync-opts)))))

(deftest conditional-delete-contract
  (with-store
    (fn [_ s]
      (is (k/conditional-dissoc? s) "the contract must not pass by refusing deletes")
      (conditional-write-compliance-test s))))

(deftest conditional-delete-keeps-a-newer-value
  (testing "another writer replaces or deletes the key after konserve read it for a
            conditional delete and before S3 deletes. konserve's own check has passed
            by then, so only the condition of the request can refuse."
    (with-store
      (fn [spec s]
        (let [other (store/connect-store spec sync-opts)
              delete-conditional s3/delete-conditional]
          (doseq [sync? [true false]
                  [meanwhile actual] [[#(k/assoc other % :newer sync-opts) nil]
                                      [#(k/dissoc other % sync-opts) k/absent]]
                  :let [key [:contested sync? actual]
                        delete! (fn [rev]
                                  (try (let [r (k/dissoc s key {:sync? sync? :expected-revision rev})]
                                         (if sync? r (<!! r)))
                                       (catch Exception e e)))]]
            (k/assoc s key :read sync-opts)
            (let [refusal (with-redefs [s3/delete-conditional (fn [& args]
                                                                (meanwhile key)
                                                                (apply delete-conditional args))]
                            (delete! (k/revision s key sync-opts)))]
              (is (= :konserve/revision-mismatch (:type (ex-data refusal))))
              (is (= actual (:actual (ex-data refusal)))))
            (when-not actual
              (is (= :newer (k/get s key nil sync-opts)))
              (is (true? (delete! (k/revision s key sync-opts)))))
            (is (false? (k/exists? s key sync-opts)))
            (k/assoc s key :again (assoc sync-opts :expected-revision k/absent))
            (is (= :again (k/get s key nil sync-opts)) "the delete left nothing behind")))))))

(deftest a-missing-bucket-is-an-error
  (is (thrown? S3Exception
               (s3/delete-conditional (s3/s3-client silo-spec) "no-such-bucket" "key" "\"etag\""))))

(deftest sweep-deletes-conditionally
  (with-store
    (fn [_ s]
      (dotimes [i 10] (k/assoc s i {:v i} sync-opts))
      (let [cutoff (Date. (+ (System/currentTimeMillis) 60000))
            {:keys [result stats]} (s3/with-global-io-stats (gc/sweep! s #{0 1} cutoff 1000 sync-opts))]
        (is (= (set (range 2 10)) result))
        (is (= 8 (get-in stats [:delete-cond :n])))
        (is (= #{0 1} (set (map :key (k/keys s sync-opts)))))))))

(deftest only-a-service-known-to-honour-the-condition-claims-it
  (let [claims? (fn [spec]
                  (let [spec (merge {:region "us-east-1" :bucket "b" :id (random-uuid)
                                     :access-key "a" :secret "s"} spec)]
                    (satisfies? layout/PConditionalDeleteBackingStore (#'s3/bucket-backing spec))))
        endpoint (fn [host] {:endpoint-override {:protocol :https :hostname host}})]
    (is (claims? {}) "Amazon S3")
    (is (claims? (endpoint "s3.eu-west-1.amazonaws.com")))
    (is (not (claims? (assoc (endpoint "s3.eu-west-1.amazonaws.com") :conditional-delete? false))))
    (is (not (claims? (endpoint "account.r2.cloudflarestorage.com"))))
    (is (not (claims? (endpoint "amazonaws.com.example.org"))))
    (is (claims? (assoc (endpoint "localhost") :conditional-delete? true)))))
