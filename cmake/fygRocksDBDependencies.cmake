if(TARGET RocksDB::rocksdb AND NOT TARGET uring::uring)
  get_target_property(_fyg_rocksdb_links RocksDB::rocksdb INTERFACE_LINK_LIBRARIES)
  if(_fyg_rocksdb_links MATCHES "uring::uring")
    find_path(_fyg_uring_include_dir liburing.h REQUIRED)
    find_library(_fyg_uring_library NAMES uring REQUIRED)
    add_library(uring::uring UNKNOWN IMPORTED)
    set_target_properties(uring::uring PROPERTIES
      IMPORTED_LOCATION "${_fyg_uring_library}"
      INTERFACE_INCLUDE_DIRECTORIES "${_fyg_uring_include_dir}")
  endif()
  unset(_fyg_rocksdb_links)
endif()