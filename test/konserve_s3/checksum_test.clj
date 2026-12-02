(ns konserve-s3.checksum-test
  "The checksum headers a PutObject carries under each policy. No network: an
   interceptor records the request just before it would be sent and aborts it."
  (:require [clojure.string :as str]
            [clojure.test :refer [deftest is testing]]
            [konserve-s3.core :as s3])
  (:import [software.amazon.awssdk.core.client.config ClientOverrideConfiguration]
           [software.amazon.awssdk.core.interceptor ExecutionInterceptor]
           [software.amazon.awssdk.core.sync RequestBody]
           [software.amazon.awssdk.http SdkHttpRequest]
           [software.amazon.awssdk.services.s3 S3Client S3ClientBuilder]
           [software.amazon.awssdk.services.s3.model PutObjectRequest]))

(def ^:private base-spec
  {:region "us-east-1"
   :access-key "test"
   :secret "test"
   :endpoint-override {:protocol :http :hostname "127.0.0.1" :port 1}})

(defn- sent-headers
  "The header names (lower case) of a PutObject built from `spec`."
  [spec]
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
        (.putObject client
                    ^PutObjectRequest (-> (PutObjectRequest/builder)
                                          (.bucket "b")
                                          (.key "k")
                                          (.build))
                    (RequestBody/fromBytes (.getBytes "value")))
        (catch Exception _ nil)))
    @seen))

(defn- checksum-header? [h]
  (or (str/starts-with? h "x-amz-checksum-")
      (= h "x-amz-sdk-checksum-algorithm")
      (= h "x-amz-trailer")))

(deftest checksums-only-when-required-by-default
  (testing "the default sends no flexible checksum on PutObject"
    (let [headers (sent-headers base-spec)]
      (is (seq headers) "the request was captured")
      (is (not-any? checksum-header? headers) (pr-str headers))))
  (testing ":when-supported restores the SDK default, so the test can tell them apart"
    (let [headers (sent-headers (assoc base-spec
                                       :request-checksum-calculation :when-supported
                                       :response-checksum-validation :when-supported))]
      (is (some checksum-header? headers) (pr-str headers)))))

(deftest an-unknown-checksum-policy-is-refused
  (is (thrown-with-msg? clojure.lang.ExceptionInfo #":request-checksum-calculation"
                        (s3/common-client-config (S3Client/builder)
                                                 (assoc base-spec :request-checksum-calculation :always)))))
