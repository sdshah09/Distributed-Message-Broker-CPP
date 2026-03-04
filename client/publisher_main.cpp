// =============================================================================
// publisher_main.cpp — Publisher CLI
//
// Usage:
//   publisher --create <topic>
//   publisher --publish <topic> <message>
//   publisher --delete <topic>
//   publisher --list
// =============================================================================

#include "broker_client.h"
#include "common/protocol.h"

#include <iostream>
#include <string>

static void print_usage() {
    std::cout << "Distributed Message Broker — Publisher\n\n"
              << "Usage:\n"
              << "  publisher [options]\n\n"
              << "Options:\n"
              << "  --host <host>              Broker host (default: localhost)\n"
              << "  --port <port>              Broker port (default: 5555)\n"
              << "  --create <topic>           Create a new topic\n"
              << "  --publish <topic> <msg>    Publish a message to a topic\n"
              << "  --delete <topic>           Delete a topic\n"
              << "  --list                     List all topics\n"
              << "  --help                     Show this help\n";
}

int main(int argc, char* argv[]) {
    std::string host = "localhost";
    int port = 5555;

    std::string action;       // "create", "publish", "delete", "list"
    std::string topic;
    std::string message;

    // Parse arguments
    for (int i = 1; i < argc; ++i) {
        std::string arg = argv[i];
        if (arg == "--host" && i + 1 < argc) {
            host = argv[++i];
        } else if (arg == "--port" && i + 1 < argc) {
            port = std::atoi(argv[++i]);
        } else if (arg == "--create" && i + 1 < argc) {
            action = "create";
            topic = argv[++i];
        } else if (arg == "--publish" && i + 2 < argc) {
            action = "publish";
            topic = argv[++i];
            message = argv[++i];
        } else if (arg == "--delete" && i + 1 < argc) {
            action = "delete";
            topic = argv[++i];
        } else if (arg == "--list") {
            action = "list";
        } else if (arg == "--help") {
            print_usage();
            return 0;
        } else {
            std::cerr << "Unknown argument: " << arg << "\n\n";
            print_usage();
            return 1;
        }
    }

    if (action.empty()) {
        print_usage();
        return 1;
    }

    // Connect to broker
    BrokerClient client(host, port);
    if (!client.connect()) {
        std::cerr << "Failed to connect to broker at " << host << ":" << port << "\n";
        return 1;
    }

    // Execute command
    std::string response;

    if (action == "create") {
        std::cout << "Creating topic: " << topic << "\n";
        response = client.sendCommand(protocol::make_command("createTopic", topic));
    } else if (action == "publish") {
        std::cout << "Publishing to topic '" << topic << "': " << message << "\n";
        response = client.sendCommand(protocol::make_command("send", topic, message));
    } else if (action == "delete") {
        std::cout << "Deleting topic: " << topic << "\n";
        response = client.sendCommand(protocol::make_command("deleteTopic", topic));
    } else if (action == "list") {
        response = client.sendCommand(protocol::make_command("listTopics", ""));
    }

    std::cout << "Response: " << response << "\n";

    client.disconnect();
    return 0;
}
