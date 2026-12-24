# shellcheck shell=bash
# The jars of S3A, which the Spark image does not have. Source it.

# put_jars [docker compose options]: puts them in /app/deps of spark-submit.
put_jars() {
    local jar
    for jar in \
        org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar \
        com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar; do
        docker compose "$@" exec -T spark-submit \
            wget -q -P /app/deps "https://repo1.maven.org/maven2/$jar"
    done
}
