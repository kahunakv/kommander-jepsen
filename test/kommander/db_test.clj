(ns kommander.db-test
  "Tests for the readiness check in `kommander.db`.

  Every run starts behind this check, and every membership :join is reported by
  it. If it passes too early, nothing fails: the faults only land on a cluster
  that has not formed, and the run tests less than it claims."
  (:require [clojure.test :refer [deftest is testing]]
            [kommander.client :as kc]
            [kommander.db :as db]))

(def formed
  "What /cluster/membership returns on n1 once the cluster has formed."
  {:http-status       200
   :membershipVersion 1
   :localRole         "Voter"
   :joined            true
   :initialized       true
   :members           [{:endpoint "n1:8082"} {:endpoint "n2:8082"} {:endpoint "n3:8082"}]})

(def booting
  "The same node before the first leader: no roster, and already a Voter."
  (assoc formed :membershipVersion 0 :initialized false :members []))

(defn- with-response [response f]
  (with-redefs [kc/membership (fn [_node] response)]
    (f)))

(deftest a-formed-node-is-a-voter
  (is (true? (with-response formed #(db/voter? "n1")))))

(deftest a-node-without-a-committed-roster-is-not-a-voter
  (testing "Kommander reports the role Voter at roster version 0"
    (is (false? (with-response booting #(db/voter? "n1"))))
    (is (false? (with-response (assoc booting :initialized true)
                               #(db/voter? "n1"))))))

(deftest a-node-without-a-partition-map-is-not-a-voter
  (is (false? (with-response (assoc formed :initialized false)
                             #(db/voter? "n1")))))

(deftest a-learner-is-not-a-voter
  (is (false? (with-response (assoc formed :localRole "Learner")
                             #(db/voter? "n1")))))

(deftest an-unreachable-node-is-not-a-voter
  (is (false? (with-response {:http-status 500} #(db/voter? "n1"))))
  (with-redefs [kc/membership (fn [_node] (throw (java.net.ConnectException. "refused")))]
    (is (false? (db/voter? "n1")))))

(deftest a-cluster-is-formed-only-with-the-whole-roster
  (let [test {:nodes ["n1" "n2" "n3"]}]
    (is (true? (with-response formed #(db/cluster-formed? test))))
    (is (not (with-response booting #(db/cluster-formed? test))))
    (is (not (with-response (update formed :members pop)
                            #(db/cluster-formed? test))))))
