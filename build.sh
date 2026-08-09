#!/usr/bin/env bash
# Plain javac build, no Maven required. Expects lib/sqlite-jdbc.jar to be present.
set -e
cd "$(dirname "$0")"
mkdir -p build/classes lib
if [ ! -f lib/sqlite-jdbc.jar ]; then
  echo "downloading sqlite-jdbc..."
  curl -sL -o lib/sqlite-jdbc.jar \
    https://github.com/xerial/sqlite-jdbc/releases/download/3.50.1.0/sqlite-jdbc-3.50.1.0.jar
fi
javac -d build/classes $(find src -name '*.java')
echo "built -> build/classes"