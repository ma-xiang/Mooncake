file(REMOVE_RECURSE
  "libmooncake_store_master.a"
  "libmooncake_store_master.pdb"
)

# Per-language clean rules from dependency scanning.
foreach(lang CXX)
  include(CMakeFiles/mooncake_store_master.dir/cmake_clean_${lang}.cmake OPTIONAL)
endforeach()
