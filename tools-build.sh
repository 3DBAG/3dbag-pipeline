#!/bin/bash

# Requirements:
# - C and C++ compilers (min. GCC 13 or Clang 18)
# - CMake
# - Rust toolchain
# - Git
# - wget
# - libgeos
# - sqlite3
# - libtiff

# Default variable values
build_tyler=false
build_tyler_db=false
build_geos=false
build_proj=false
build_lastools=false
build_gdal=false
build_geotiff=false
build_pdal=false
build_val3dity=false
build_cjval=false
build_cjio=false

# Version variables are validated per enabled tool below so individual tools
# can be built in isolated Docker layers without requiring unrelated args.
geos_version="${GEOS_VERSION:-}"
geotiff_version="${GEOTIFF_VERSION:-}"
proj_version="${PROJ_VERSION:-}"
lastools_version="${LASTOOLS_VERSION:-}"
gdal_version="${GDAL_VERSION:-}"
pdal_version="${PDAL_VERSION:-}"
val3dity_version="${VAL3DITY_VERSION:-}"
cjio_version="${CJIO_VERSION:-}"

jobs=8
root_dir=$PWD
clean_up=false

# Function to display script usage
# Ref.: https://medium.com/@wujido20/handling-flags-in-bash-scripts-4b06b4d0ed04
usage() {
 echo "Usage: $0 [OPTIONS]"
 echo "Options:"
 echo " -h, --help                Display this help message"
 echo " -d, --dir                 Change to this directory"
 echo " --clean                   Delete all build directories, incl. vcpkg"
 echo " -j, --jobs                Number of jobs to run in parallel for the compilation [default 8]"
 echo " --build-all               Build all dependencies"
 echo " --build-tyler             Build Tyler"
 echo " --build-tyler-db          Build Tyler-db"
 echo " --build-geos              Build GEOS"
 echo " --build-proj              Build PROJ"
 echo " --build-lastools          Build LASTools"
 echo " --build-gdal              Build GDAL"
 echo " --build-geotiff           Build GeoTIFF"
 echo " --build-pdal              Build PDAL"
 echo " --build-val3dity          Build Val3dity"
 echo " --build-cjval             Build cjval"
 echo " --build-cjio              Build cjio"
}

has_argument() {
    [[ ("$1" == *=* && -n ${1#*=}) || ( ! -z "$2" && "$2" != -*)  ]];
}

extract_argument() {
  echo "${2:-${1#*=}}"
}

# Function to handle options and arguments
handle_options() {
  while [ $# -gt 0 ]; do
    case $1 in
      -h | --help)
        usage
        exit 0
        ;;
      -d | --dir*)
        if ! has_argument $@; then
          echo "Directory not specified." >&2
          usage
          exit 1
        fi
        root_dir=$(extract_argument $@)
        shift
        ;;
      --clean)
        clean_up=true
        ;;
      -j | --jobs*)
        if ! has_argument $@; then
          echo "Number of jobs not specified." >&2
          usage
          exit 1
        fi
        jobs=$(extract_argument $@)
        shift
        ;;
      --build-all)
        build_tyler=true
        build_tyler_db=true
        build_geos=true
        build_proj=true
        build_lastools=true
        build_gdal=true
        build_geotiff=true
        build_pdal=true
        build_val3dity=true
        build_cjval=true
        build_cjio=true
        ;;
      --build-tyler)
        build_tyler=true
        ;;
      --build-tyler-db)
        build_tyler_db=true
        ;;
      --build-geos)
        build_geos=true
        ;;
      --build-proj)
        build_proj=true
        ;;
      --build-lastools)
        build_lastools=true
        ;;
      --build-gdal)
        build_gdal=true
        ;;
      --build-geotiff)
        build_geotiff=true
        ;;
      --build-pdal)
        build_pdal=true
        ;;
      --build-val3dity)
        build_val3dity=true
        ;;
      --build-cjval)
        build_cjval=true
        ;;
      --build-cjio)
        build_cjio=true
        ;;
      *)
        echo "Invalid option: $1" >&2
        usage
        exit 1
        ;;
    esac
    shift
  done
}

# Main script execution
handle_options "$@"
cd $root_dir || exit

if [ "$build_tyler" = true ] ; then
  printf "\n\nInstalling Tyler...\n\n"
  cd $root_dir || exit
  cargo install \
    --root . \
    --git https://github.com/3DGI/tyler.git \
    --bin tyler
fi

if [ "$build_tyler_db" = true ] ; then
  printf "\n\nInstalling Tyler-db...\n\n"
  cd $root_dir || exit
  cargo install \
    --root . \
    --git https://github.com/3DGI/tyler.git \
    --branch postgres-footprints \
    --bin tyler-db
fi

if [ "$build_geos" = true ] ; then
  geos_version="${GEOS_VERSION:?GEOS_VERSION must be set from 3dbag-manifest.json}"
  rm -rf geos-${geos_version}
  wget --no-verbose https://download.osgeo.org/geos/geos-${geos_version}.tar.bz2
  tar xfj geos-${geos_version}.tar.bz2
  mkdir geos-${geos_version}/build
  cmake \
      -DCMAKE_BUILD_TYPE=Release \
      -DCMAKE_INSTALL_PREFIX=$root_dir \
      -DBUILD_TESTING:bool=OFF \
      -DBUILD_DOCUMENTATION:bool=OFF \
      -DBUILD_SHARED_LIBS:bool=ON \
      -S geos-${geos_version} \
      -B geos-${geos_version}/build
  cmake --build geos-${geos_version}/build -j $jobs --target install --config Release

  rm -rf geos-${geos_version}
  rm geos-${geos_version}.tar.bz2
fi

if [ "$build_lastools" = true ] ; then
  lastools_version="${LASTOOLS_VERSION:?LASTOOLS_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling LAStools...\n\n"
  cd $root_dir || exit
  rm -rf LAStools
  wget --no-verbose https://github.com/LAStools/LAStools/archive/refs/tags/v${lastools_version}.zip -O LAStools.zip
  unzip -q LAStools.zip
  mkdir LAStools-${lastools_version}/build
  cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=$root_dir \
    -S LAStools-${lastools_version} \
    -B LAStools-${lastools_version}/build
  cmake --build LAStools-${lastools_version}/build -j $jobs --target install --config Release
  # ensure the serf directory is also installed, it is needed for correct operation of lasinfo
  cp -R LAStools-${lastools_version}/bin/serf $root_dir/bin

  rm -rf LAStools-${lastools_version}
  rm LAStools.zip
fi

if [ "$build_proj" = true ] ; then
  proj_version="${PROJ_VERSION:?PROJ_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling proj...\n\n"
  cd $root_dir || exit
  rm -rf proj-${proj_version}
  wget --no-verbose https://download.osgeo.org/proj/proj-${proj_version}.tar.gz
  tar -xf proj-${proj_version}.tar.gz
  mkdir proj-${proj_version}/build
  cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=$root_dir \
    -S proj-${proj_version} \
    -B proj-${proj_version}/build
  cmake --build proj-${proj_version}/build -j $jobs --target install --config Release

  rm -rf proj-${proj_version}
  rm proj-${proj_version}.tar.gz
fi

if [ "$build_geotiff" = true ] ; then
  geotiff_version="${GEOTIFF_VERSION:?GEOTIFF_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling GeoTIFF...\n\n"
  cd $root_dir || exit
  rm -rf libgeotiff-${geotiff_version}
  wget --no-verbose https://github.com/OSGeo/libgeotiff/releases/download/${geotiff_version}/libgeotiff-${geotiff_version}.tar.gz
  tar -xf libgeotiff-${geotiff_version}.tar.gz
  mkdir libgeotiff-${geotiff_version}/build
  cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=$root_dir \
    -DCMAKE_PREFIX_PATH=$root_dir \
    -S libgeotiff-${geotiff_version} \
    -B libgeotiff-${geotiff_version}/build
  cmake --build libgeotiff-${geotiff_version}/build -j $jobs --target install --config Release

  rm -rf libgeotiff-${geotiff_version}
  rm libgeotiff-${geotiff_version}.tar.gz
fi

if [ "$build_gdal" = true ] ; then
  gdal_version="${GDAL_VERSION:?GDAL_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling GDAL...\n\n"
  cd $root_dir || exit
  rm -rf gdal-${gdal_version}
  wget --no-verbose https://github.com/OSGeo/gdal/releases/download/v${gdal_version}/gdal-${gdal_version}.tar.gz
  tar -xf gdal-${gdal_version}.tar.gz
  mkdir gdal-${gdal_version}/build
  cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=$root_dir \
    -DCMAKE_PREFIX_PATH=$root_dir \
    -DGDAL_USE_SQLITE3=ON \
    -DGDAL_USE_GEOS=ON \
    -DSQLITE_ENABLE_LOAD_EXTENSION=ON \
    -S gdal-${gdal_version} \
    -B gdal-${gdal_version}/build
  cmake --build gdal-${gdal_version}/build -j $jobs --target install --config Release

  rm -rf gdal-${gdal_version}
  rm gdal-${gdal_version}.tar.gz
fi

if [ "$build_pdal" = true ] ; then
  pdal_version="${PDAL_VERSION:?PDAL_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling PDAL...\n\n"
  cd $root_dir || exit
  rm -rf PDAL-${pdal_version}-src
  wget --no-verbose https://github.com/PDAL/PDAL/releases/download/${pdal_version}/PDAL-${pdal_version}-src.tar.gz
  tar -xf PDAL-${pdal_version}-src.tar.gz
  mkdir PDAL-${pdal_version}-src/build
  cmake \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX=$root_dir \
    -DCMAKE_PREFIX_PATH=$root_dir \
    -S PDAL-${pdal_version}-src \
    -B PDAL-${pdal_version}-src/build
  cmake --build PDAL-${pdal_version}-src/build -j $jobs --target install --config Release

  rm -rf PDAL-${pdal_version}-src
  rm PDAL-${pdal_version}-src.tar.gz
fi

if [ "$build_val3dity" = true ] ; then
  val3dity_version="${VAL3DITY_VERSION:?VAL3DITY_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling Val3dity...\n\n"
  cd $root_dir || exit
  src="val3dity-${val3dity_version}"
  wget --no-verbose "https://github.com/tudelft3d/val3dity/archive/${val3dity_version}.zip" -O "${src}.zip" &&
    unzip -q "${src}.zip" &&
    cmake -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$root_dir" -S "$src" -B "$src/build" &&
    cmake --build "$src/build" --parallel "$jobs" --target install --config Release || exit 1
  rm -rf "$src" "${src}.zip"
fi

if [ "$build_cjval" = true ] ; then
  printf "\n\nInstalling cjval...\n\n"
  cd $root_dir || exit
  cargo install \
    --root . \
    cjval \
    --features build-binary
fi

if [ "$build_cjio" = true ] ; then
  cjio_version="${CJIO_VERSION:?CJIO_VERSION must be set from 3dbag-manifest.json}"
  printf "\n\nInstalling cjio...\n\n"
  export PIPX_HOME="$root_dir/.pipx"
  export PIPX_BIN_DIR="$root_dir/bin"
  pipx install "cjio==${cjio_version}"
  pipx ensurepath
fi

if [ "$clean_up" = true ] ; then
  cd $root_dir || exit
  printf "\n\nDeleting build artifacts...\n\n"

  [ -n "$geos_version" ] && rm -rf "geos-${geos_version}" "geos-${geos_version}.tar.bz2" || true
  [ -n "$lastools_version" ] && rm -rf "LAStools-${lastools_version}" LAStools.zip || true
  [ -n "$proj_version" ] && rm -rf "proj-${proj_version}" "proj-${proj_version}.tar.gz" || true
  [ -n "$gdal_version" ] && rm -rf "gdal-${gdal_version}" "gdal-${gdal_version}.tar.gz" || true
  [ -n "$geotiff_version" ] && rm -rf "libgeotiff-${geotiff_version}" "libgeotiff-${geotiff_version}.tar.gz" || true
  [ -n "$pdal_version" ] && rm -rf "PDAL-${pdal_version}-src" "PDAL-${pdal_version}-src.tar.gz" || true
  [ -n "$val3dity_version" ] && rm -rf "val3dity-${val3dity_version}" "val3dity-${val3dity_version}.zip" || true
  rm -rf build || true
  rm -rf vcpkg || true
fi
