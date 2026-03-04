add_executable(ping_pong_test ping_pong_test.cpp
    ${CMAKE_SOURCE_DIR}/client/broker_client.cpp)
target_link_libraries(ping_pong_test PRIVATE common Threads::Threads)
target_include_directories(ping_pong_test PRIVATE ${CMAKE_SOURCE_DIR})
