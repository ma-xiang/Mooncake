# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "/workspace/build-store/_deps/yalantinglibs-src"
  "/workspace/build-store/_deps/yalantinglibs-build"
  "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix"
  "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/tmp"
  "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/src/yalantinglibs-populate-stamp"
  "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/src"
  "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/src/yalantinglibs-populate-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/src/yalantinglibs-populate-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "/workspace/build-store/_deps/yalantinglibs-subbuild/yalantinglibs-populate-prefix/src/yalantinglibs-populate-stamp${cfgdir}") # cfgdir has leading slash
endif()
