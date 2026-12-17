mvn clean spotless:apply package -DskipTests
rclone --progress copy target/spark-geocode-0.1.0-SNAPSHOT.jar test:/tmp
kubectl --context test -n test delete -f manifest.yaml
kubectl --context test -n test apply -f manifest.yaml
