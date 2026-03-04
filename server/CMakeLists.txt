add_executable(broker_server
    main.cpp
    message_broker.cpp
    client_session.cpp
)
target_link_libraries(broker_server PRIVATE common Threads::Threads)
target_include_directories(broker_server PRIVATE ${CMAKE_SOURCE_DIR})
