add_executable(publisher
    publisher_main.cpp
    broker_client.cpp
)
target_link_libraries(publisher PRIVATE common Threads::Threads)
target_include_directories(publisher PRIVATE ${CMAKE_SOURCE_DIR})

add_executable(subscriber
    subscriber_main.cpp
    broker_client.cpp
)
target_link_libraries(subscriber PRIVATE common Threads::Threads)
target_include_directories(subscriber PRIVATE ${CMAKE_SOURCE_DIR})
