cmake_minimum_required(VERSION 3.14)
project(DistributedMessageBroker VERSION 1.0.0 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

# Common headers are header-only; expose as an interface library
add_library(common INTERFACE)
target_include_directories(common INTERFACE ${CMAKE_SOURCE_DIR})

# Find pthreads (required on POSIX for std::thread / std::mutex)
find_package(Threads REQUIRED)

add_subdirectory(server)
add_subdirectory(client)
add_subdirectory(benchmark)
add_subdirectory(test)
