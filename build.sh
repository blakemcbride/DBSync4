#
set -e
rm -rf build
mkdir build
find src -name '*.java' |xargs javac --release 17 -Xlint:all -d build
cd build
jar cfm DBSync4.jar ../MANIFEST.MF dbsync


