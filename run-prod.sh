mvn clean spotless:apply package -DskipTests
rclone --progress copy target/spark-geocode-0.1.0-SNAPSHOT.jar prod:/tmp
kubectl --context production -n production delete -f manifest-prod.yaml
kubectl --context production -n production apply -f manifest-prod.yaml
