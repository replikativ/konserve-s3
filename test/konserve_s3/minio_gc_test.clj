(ns konserve-s3.minio-gc-test
  "Key pages, batch deletion and a paged GC sweep against a live MinIO.

   Run with: docker-compose up -d, then
   clojure -M:test -e \"(require 'konserve-s3.minio-gc-test)(clojure.test/run-tests 'konserve-s3.minio-gc-test)\""
  (:require [clojure.test :refer [deftest testing is]]
            [clojure.core.async :refer [<!!]]
            [konserve-s3.core :as s3]
            [konserve.core :as k]
            [konserve.gc :as gc]
            [konserve.impl.defaults :as defaults]
            [konserve.impl.storage-layout :as layout]
            [konserve.store :as store])
  (:import [java.util Date]))

(def minio-spec
  {:backend :s3
   :region "us-east-1"
   :bucket "konserve-test"
   :access-key "minioadmin"
   :secret "minioadmin"
   :path-style-access? true
   :endpoint-override {:protocol :http :hostname "localhost" :port 9000}})

(def pages-store-id #uuid "a1a1a1a1-0000-4000-8000-000000000001")
(def empty-store-id #uuid "a1a1a1a1-0000-4000-8000-000000000002")
(def delete-store-id #uuid "a1a1a1a1-0000-4000-8000-000000000003")
(def neighbour-store-id #uuid "a1a1a1a1-0000-4000-8000-000000000004")
(def sweep-store-id #uuid "a1a1a1a1-0000-4000-8000-000000000005")

(defn- take! [x sync?]
  (let [v (if sync? x (<!! x))]
    (if (instance? Throwable v) (throw v) v)))

(defn- fresh-store [id]
  (let [spec (assoc minio-spec :id id)]
    (try (store/delete-store spec {:sync? true}) (catch Exception _))
    [spec (store/create-store spec {:sync? true})]))

(defn- drop-store [spec s]
  (try (store/release-store spec s {:sync? true}) (catch Exception _))
  (try (store/delete-store spec {:sync? true}) (catch Exception _)))

(defn- walk-pages
  "Every page of `backing` at `limit`, following cursors to the end."
  [backing limit sync?]
  (loop [cursor nil pages []]
    (let [page (take! (layout/-key-page-blobs backing cursor {:sync? sync? :limit limit}) sync?)
          pages (conj pages page)]
      (if-let [next-cursor (:cursor page)]
        (do (is (< (count pages) 100) "pagination terminates")
            (if (< (count pages) 100) (recur next-cursor pages) pages))
        pages))))

(deftest minio-key-pages-enumerate-what-keys-enumerates
  (let [[spec s] (fresh-store pages-store-id)
        backing (:backing s)]
    (try
      (doseq [i (range 25)] (k/assoc s (keyword (str "p" i)) i {:sync? true}))
      (let [physical (take! (layout/-keys backing {:sync? true}) true)]
        (is (= 25 (count physical)))
        (doseq [sync? [true false]]
          (testing (str "sync? " sync?)
            (let [{pages :result stats :stats}
                  (s3/with-global-io-stats (walk-pages backing 4 sync?))
                  paged (mapcat :keys pages)]
              (is (every? #(<= (count (:keys %)) 4) pages) "no page exceeds the limit")
              ;; 25 blobs + the store marker = 26 objects; the marker is listed
              ;; but, as in -keys, is not a store key.
              (is (= 7 (count pages)) "ceil(26 / 4) pages")
              (is (= 7 (get-in stats [:list :n] 0)) "one ListObjectsV2 per page")
              (is (= 26 (get-in stats [:list :items] 0)) "every object listed once")
              (is (nil? (:cursor (peek pages))) "the last page ends the scan")
              (is (= (count paged) (count (set paged))) "no key is repeated")
              (is (= (set physical) (set paged)) "the same physical keys as -keys"))))
        (testing "store-level pages carry the logical metadata"
          (loop [cursor nil acc #{}]
            (let [page (k/key-page s cursor {:sync? true :limit 4})
                  acc (into acc (map :key) (:keys page))]
              (if (:cursor page)
                (recur (:cursor page) acc)
                (is (= (set (map #(keyword (str "p" %)) (range 25))) acc)))))))
      (testing "a limit above S3's 1000 is served, capped by S3"
        (is (= 25 (count (:keys (take! (layout/-key-page-blobs backing nil {:sync? true :limit 5000}) true))))))
      (testing "a non-positive limit is refused, not served as an empty final page"
        (doseq [sync? [true false]]
          (is (= :konserve.s3/invalid-page-limit
                 (try (take! (layout/-key-page-blobs backing nil {:sync? sync? :limit 0}) sync?)
                      (catch Exception e (:type (ex-data e))))))))
      (finally (drop-store spec s)))))

(deftest minio-key-pages-of-an-empty-store
  (let [[spec s] (fresh-store empty-store-id)]
    (try
      (doseq [sync? [true false]]
        (is (= {:keys [] :cursor nil}
               (take! (layout/-key-page-blobs (:backing s) nil {:sync? sync? :limit 10}) sync?))))
      (is (= {:keys [] :cursor nil} (k/key-page s nil {:sync? true :limit 10})))
      (finally (drop-store spec s)))))

(deftest minio-batch-delete-accounts-for-every-key
  (let [[spec s] (fresh-store delete-store-id)
        [other-spec other] (fresh-store neighbour-store-id)
        backing (:backing s)]
    (try
      (doseq [sync? [true false]]
        (testing (str "sync? " sync?)
          (doseq [i (range 5)] (k/assoc s (keyword (str "d" i)) i {:sync? true}))
          (k/assoc other :d0 :neighbour {:sync? true})
          (let [present (mapv #(defaults/key->store-key (keyword (str "d" %))) (range 5))
                missing (mapv #(defaults/key->store-key (keyword (str "never" %))) (range 3))
                r (take! (layout/-batch-delete-blobs backing (into present missing) {:sync? sync?}) sync?)]
            (is (= (set (into present missing)) (:deleted r)) "missing keys count as deleted")
            (is (= {} (:failed r)))
            (is (empty? (take! (layout/-keys backing {:sync? true}) true)) "the objects are gone")
            (is (= :neighbour (k/get other :d0 nil {:sync? true})) "another store's same key is untouched"))))
      (testing "through the public API, with a DeleteObjects request per batch"
        (doseq [i (range 5)] (k/assoc s (keyword (str "d" i)) i {:sync? true}))
        (let [{r :result stats :stats}
              (s3/with-io-stats (k/batch-dissoc s (conj (mapv #(keyword (str "d" %)) (range 5)) :never) {:sync? true}))]
          (is (= (conj (set (map #(keyword (str "d" %)) (range 5))) :never) r))
          (is (= 1 (get-in stats [:delete-batch :n] 0)))
          (is (zero? (get-in stats [:delete :n] 0)) "no per-key DELETE")
          (is (empty? (k/keys s {:sync? true})))))
      (finally
        (drop-store spec s)
        (drop-store other-spec other)))))

(deftest minio-sweep-pages-and-deletes-exactly-the-unreachable
  (doseq [sync? [true false]]
    (testing (str "sync? " sync?)
      (let [[spec s] (fresh-store sweep-store-id)]
        (try
          (let [all (mapv #(keyword (str "s" %)) (range 20))
                live (set (take 5 all))
                dead (set (drop 5 all))
                _ (doseq [key all] (k/assoc s key {:v key} {:sync? true}))
                _ (Thread/sleep 20)
                cutoff (Date.)
                ;; No full listing: the paged sweep must never call k/keys.
                {deleted :result stats :stats}
                (with-redefs [k/keys (fn [& _] (throw (ex-info "full listing" {:type :test/full-listing})))]
                  (s3/with-global-io-stats
                    (take! (gc/sweep! s live cutoff 4 {:sync? sync? :page-size 3}) sync?)))]
            (is (= dead deleted) "exactly the unreachable keys are reported")
            (is (= live (into #{} (map :key) (k/keys s {:sync? true}))) "and exactly the reachable keys remain")
            ;; 20 blobs + marker = 21 objects at 3 per page, each listed once:
            ;; deleting keys of earlier pages must not make the continuation
            ;; skip or repeat later ones. MinIO may mark the seventh, full page
            ;; truncated and answer an eighth, empty terminal page.
            (is (contains? #{7 8} (get-in stats [:list :n] 0)) "bounded ListObjectsV2 pages")
            (is (= 21 (get-in stats [:list :items] 0)) "every object listed exactly once")
            (is (pos? (get-in stats [:delete-batch :n] 0)) "DeleteObjects did the deleting")
            (is (zero? (get-in stats [:delete :n] 0)) "no per-key DELETE"))
          (finally (drop-store spec s)))))))
