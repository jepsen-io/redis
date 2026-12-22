(defproject io.jepsen/redis "0.2.1-SNAPSHOT"
  :description "Jepsen tests for Redis"
  :url "https://github.com/jepsen-io/redis"
  :license {:name "EPL-2.0 OR GPL-2.0-or-later WITH Classpath-exception-2.0"
            :url "https://www.eclipse.org/legal/epl-2.0/"}
  :dependencies [[org.clojure/clojure "1.12.5"]
                 [jepsen "0.3.17-SNAPSHOT"]
                 [com.taoensso/carmine "3.8.1"]]
  :jvm-opts ["-Djava.awt.headless=true"
             "-server"]
  :repl-options {:init-ns jepsen.redis.cli}
  :aot [jepsen.redis.cli]
  :main jepsen.redis.cli)
