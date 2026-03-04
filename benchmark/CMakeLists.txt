add_executable(benchmark_create_topic benchmark_create_topic.cpp
    ${CMAKE_SOURCE_DIR}/client/broker_client.cpp)
target_link_libraries(benchmark_create_topic PRIVATE common Threads::Threads)
target_include_directories(benchmark_create_topic PRIVATE ${CMAKE_SOURCE_DIR})

add_executable(benchmark_send benchmark_send.cpp
    ${CMAKE_SOURCE_DIR}/client/broker_client.cpp)
target_link_libraries(benchmark_send PRIVATE common Threads::Threads)
target_include_directories(benchmark_send PRIVATE ${CMAKE_SOURCE_DIR})

add_executable(benchmark_subscribe benchmark_subscribe.cpp
    ${CMAKE_SOURCE_DIR}/client/broker_client.cpp)
target_link_libraries(benchmark_subscribe PRIVATE common Threads::Threads)
target_include_directories(benchmark_subscribe PRIVATE ${CMAKE_SOURCE_DIR})

add_executable(benchmark_pull benchmark_pull.cpp
    ${CMAKE_SOURCE_DIR}/client/broker_client.cpp)
target_link_libraries(benchmark_pull PRIVATE common Threads::Threads)
target_include_directories(benchmark_pull PRIVATE ${CMAKE_SOURCE_DIR})
