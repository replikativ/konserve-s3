(ns konserve-s3.checksum-test
  "The checksum headers a PutObject carries under each policy. No network: an
   interceptor records the request just before it would be sent and aborts it."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [konserve.secret :as secret]
            [konserve-s3.core :as s3])
  (:import [software.amazon.awssdk.core.client.config ClientOverrideConfiguration]
           [software.amazon.awssdk.core.interceptor ExecutionInterceptor]
           [software.amazon.awssdk.core.sync RequestBody]
           [software.amazon.awssdk.http SdkHttpRequest]
           [software.amazon.awssdk.services.s3 S3Client S3ClientBuilder]
           [software.amazon.awssdk.services.s3.model Delete DeleteObjectsRequest ObjectIdentifier
            PutObjectRequest]))

(def ^:private base-spec
  {:region "us-east-1"
   :access-key "test"
   :secret "test"
   :endpoint-override {:protocol :http :hostname "127.0.0.1" :port 1}})

(defn- send! [^S3Client client op]
  (case op
    :put (.putObject client
                     ^PutObjectRequest (-> (PutObjectRequest/builder)
                                           (.bucket "b")
                                           (.key "k")
                                           (.build))
                     (RequestBody/fromBytes (.getBytes "value")))
    :delete (.deleteObjects client
                            ^DeleteObjectsRequest
                            (-> (DeleteObjectsRequest/builder)
                                (.bucket "b")
                                (.delete ^Delete (-> (Delete/builder)
                                                     (.objects ^java.util.Collection
                                                      [(-> (ObjectIdentifier/builder) (.key "k") (.build))])
                                                     (.build)))
                                (.build)))))

(defn- sent-headers
  "The header names (lower case) of request `op` (:put or :delete) built
   from `spec`."
  [spec op]
  (let [seen (atom nil)
        capture (reify ExecutionInterceptor
                  (beforeTransmission [_ ctx _attrs]
                    (let [^SdkHttpRequest req (.httpRequest ctx)]
                      (reset! seen (set (map str/lower-case (keys (.headers req)))))
                      (throw (ex-info "captured" {})))))
        ^S3ClientBuilder builder (s3/common-client-config (S3Client/builder) spec)
        ^S3ClientBuilder builder (.overrideConfiguration
                                  builder
                                  ^ClientOverrideConfiguration
                                  (.build (.addExecutionInterceptor
                                           (ClientOverrideConfiguration/builder)
                                           capture)))]
    (with-open [^S3Client client (.build builder)]
      (try
        (send! client op)
        (catch Exception _ nil)))
    @seen))

(defn- checksum-header? [h]
  (or (str/starts-with? h "x-amz-checksum-")
      (= h "x-amz-sdk-checksum-algorithm")
      (= h "x-amz-trailer")))

(deftest checksums-only-when-required-by-default
  (testing "the default sends no flexible checksum on PutObject"
    (let [headers (sent-headers base-spec :put)]
      (is (seq headers) "the request was captured")
      (is (not-any? checksum-header? headers) (pr-str headers))))
  (testing ":when-supported restores the SDK default, so the test can tell them apart"
    (let [headers (sent-headers (assoc base-spec
                                       :request-checksum-calculation :when-supported
                                       :response-checksum-validation :when-supported)
                                :put)]
      (is (some checksum-header? headers) (pr-str headers)))))

(deftest legacy-md5-for-required-checksums
  (testing "DeleteObjects requires a checksum: a CRC by default"
    (let [headers (sent-headers base-spec :delete)]
      (is (some checksum-header? headers) (pr-str headers))
      (is (not (contains? headers "content-md5")) (pr-str headers))))
  (testing ":legacy-md5? sends Content-MD5 instead"
    (let [headers (sent-headers (assoc base-spec :legacy-md5? true) :delete)]
      (is (contains? headers "content-md5") (pr-str headers)))))

(deftest an-unknown-checksum-policy-is-refused
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #":request-checksum-calculation"
                        (s3/common-client-config (S3Client/builder)
                                                 (assoc base-spec :request-checksum-calculation :always)))))

(deftest session-token-credentials
  (let [token "private-session-token"
        spec (assoc base-spec :session-token (secret/ref (constantly token)))
        plain (assoc spec :session-token token)]
    (is (contains? (sent-headers spec :put) "x-amz-security-token"))
    (is (not (str/includes? (pr-str (#'s3/client-key plain)) token)))
    (is (not (identical? (s3/s3-client spec)
                         (s3/s3-client (assoc spec :session-token (secret/secret "another-token"))))))))

(deftest references-refresh-without-replacing-the-client
  (let [token (atom "first")
        ref (secret/from-fn #(deref token))
        spec (assoc base-spec :session-token ref)
        client (s3/s3-client spec)
        provider (.credentialsProvider (.serviceClientConfiguration ^S3Client client))]
    (is (= "first" (.sessionToken (.resolveCredentials provider))))
    (reset! token "second")
    (is (identical? client (s3/s3-client spec)))
    (is (= "second" (.sessionToken (.resolveCredentials provider))))))
