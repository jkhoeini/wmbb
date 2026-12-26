(ns sss.reconciler
  (:require
    [integrant.core :as ig]
    [sss.db :as db]
    [sss.entity :as ent]
    [datascript.core :as d]
    [clojure.core.async :as async]))



(defmethod ig/init-key ::reconcilers [_ {:keys [db-conn] {:keys [reconcilers]} :cfg}]
  (let [tx (for [[r-name {:keys [archetype dirty? to-cmds]}] reconcilers]
             {:db/id (str r-name)
              ::name r-name
              ::archetype archetype
              ::dirty? dirty?
              ::to-cmds to-cmds})
        tx-res (apply db/transact! db-conn tx)]
    (into {} (for [r-name (keys reconcilers)]
               [r-name (d/entity @db-conn (get-in tx-res [:tempids (str r-name)]))]))))


(defmethod ig/init-key ::changed-entities [_ {:keys [db-conn]}]
  (let [changed (atom [])]
    (d/listen! db-conn ::changed-entities (fn [tx-report]
                                            (let [ent-ids (set (map :e (:tx-data tx-report)))]
                                              (swap! changed conj [ent-ids (:db-before tx-report) (:db-after tx-report)]))))
    {:changed changed
     :unlisten! #(d/unlisten! db-conn ::changed-entities)}))


(defn- stop! [changed]
  (let [{:keys [unlisten! changed]} changed]
    (unlisten!)
    (reset! changed nil)))


(defn- consume-changes! [changed]
  (when-some [c @(:changed changed)]
    (reset! (:changed changed) [])
    (let [db-before (-> c first second)
          db-after (-> c last last)
          eids (mapcat first c)]
      [(set eids) db-before db-after])))


(defmethod ig/halt-key! ::changed-entities [_ changed]
  (stop! changed))


(defn- get-reconcilers-for-eid [eid db]
  (db/find* (atom db) '[?e ::archetype ?a] [eid ::ent/archetype '?a]))


(defmethod ig/init-key ::run-reconcilers [_ {:keys [changed commands-chan]}]
  (async/go-loop [changes (consume-changes! changed)]
    (when-some [[eids db-before db-after] changes]
      (doseq [eid eids
              reconciler (get-reconcilers-for-eid eid db-after)
              :let [{::keys [dirty? to-cmds]} reconciler
                    old-ent (d/entity db-before eid)
                    new-ent (d/entity db-after eid)]
              :when (dirty? old-ent new-ent)
              cmd (to-cmds old-ent new-ent)]
        (async/>!! commands-chan cmd))
      (recur (consume-changes! changed)))))
