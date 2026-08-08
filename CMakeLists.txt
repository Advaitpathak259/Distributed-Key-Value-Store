cmake_minimum_required(VERSION 3.15)
project(RaftKVStore VERSION 1.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Include directories
include_directories(${CMAKE_CURRENT_SOURCE_DIR}/src)

# Platform specific networking library
if(WIN32)
    set(NET_LIBS ws2_32)
else()
    set(NET_LIBS pthread)
endif()

# Core library
add_library(raft_core STATIC
    src/net/Socket.cpp
    src/storage/WALManager.cpp
    src/storage/KVStore.cpp
    src/raft/RaftNode.cpp
)

target_link_libraries(raft_core PUBLIC ${NET_LIBS})

# Executables
add_executable(raft_server src/server/server_main.cpp)
target_link_libraries(raft_server PRIVATE raft_core)

add_executable(raft_client src/client/client_main.cpp)
target_link_libraries(raft_client PRIVATE raft_core)
