# Distributed under the OSI-approved BSD 3-Clause License.  See accompanying
# file Copyright.txt or https://cmake.org/licensing for details.

cmake_minimum_required(VERSION 3.5)

file(MAKE_DIRECTORY
  "/workspace/build-store/_deps/googletest-src"
  "/workspace/build-store/_deps/googletest-build"
  "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix"
  "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/tmp"
  "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/src/googletest-populate-stamp"
  "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/src"
  "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/src/googletest-populate-stamp"
)

set(configSubDirs )
foreach(subDir IN LISTS configSubDirs)
    file(MAKE_DIRECTORY "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/src/googletest-populate-stamp/${subDir}")
endforeach()
if(cfgdir)
  file(MAKE_DIRECTORY "/workspace/build-store/_deps/googletest-subbuild/googletest-populate-prefix/src/googletest-populate-stamp${cfgdir}") # cfgdir has leading slash
endif()
