file(REMOVE_RECURSE
  "libmooncake_store.a"
  "libmooncake_store.pdb"
)

# Per-language clean rules from dependency scanning.
foreach(lang CXX)
  include(CMakeFiles/mooncake_store.dir/cmake_clean_${lang}.cmake OPTIONAL)
endforeach()
