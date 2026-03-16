#include <sys/socket.h>
#include <iostream>
#include <arpa/inet.h>
#include <unistd.h>
#include <map>
#include <fstream>
#include <filesystem>
#include <cstdio>
#include <stdlib.h>
#include <thread>
#include <mutex>
#include <cstring>
#include <queue>
#include "threadpool.cpp"
#include <set>

#define SERVER_IP "128.192.101.137"
#define BUF_SIZE 512
#define CHUNK_SIZE 256
#define MAIN_SIZE 4096 * 2
#define MAX_CLIENTS 3
#define MAX_WORKERS 4

namespace fs = std::filesystem;

std::string get_stem(const fs::path& p) { return fs::path(p.string()).filename(); }
std::mutex server_mtx;

struct ParsedMessage {
    int serverID;
    int clientID;
    int length;
    std::string message;
    bool valid;
};

// To fix this you just need locks on files and locks on send

class ClientHandler {
    public:
        int normal_fd;
        int terminate_fd;
        int task_count;
        std::set<int> terminated_ids;
        std::map<int, std::queue<ParsedMessage>> messages;
        ClientHandler(int normal_fd, int terminate_fd);
        void receiveHandler();
        void parseMessages(const char * buffer);
        void runCommands(ParsedMessage message);
        int waitForAck(int serverID);
        int get(ParsedMessage message);
        int put(ParsedMessage message);
        int del(ParsedMessage message);
        int ls(ParsedMessage message);
        int cd(ParsedMessage message);
        int makdir(ParsedMessage message);
        int pwd(ParsedMessage message);
        int terminate(ParsedMessage message);
        int sendMsg(ParsedMessage message);
};

int startPort(int port) {
    struct sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, SERVER_IP, &addr.sin_addr);

    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        perror("Failure opening socket");
        exit(EXIT_FAILURE);
    }
    std::cout << "Server socket created!" << std::endl;
    int status = ::bind(server_fd, (const struct sockaddr *)&addr, sizeof(addr));
    if (status == -1) {
        close(server_fd);
        perror("Failure binding socket");
        exit(EXIT_FAILURE);
    }

    std::cout << "Server binded to port " << port << std::endl;
    return server_fd;
}

int main(int argc, char * argv[]) {
    if (argc < 3) {
        std::cout << "Please enter both ports" << std::endl;
    }
    std::vector<std::shared_ptr<ClientHandler>> handlers;
    int normal_fd = startPort(atoi(argv[1]));
    int terminate_fd = startPort(atoi(argv[2]));
    if (listen(terminate_fd, MAX_CLIENTS) == -1) {
        close(terminate_fd);
        perror("Failure listening");
        exit(EXIT_FAILURE);
    }
    if (listen(normal_fd, MAX_CLIENTS) == -1) {
        close(normal_fd);
        perror("Failure listening");
        exit(EXIT_FAILURE);
    }
    std::cout << "Server listening on port " << argv[1] << std::endl;
    std::cout << "Server listening on port " << argv[2] << std::endl;
    ThreadPool pool(MAX_CLIENTS);
    while (true) {
        struct sockaddr_in t_client_addr;
        socklen_t t_size = sizeof(t_client_addr);
        int t_client_fd = accept(terminate_fd, (struct sockaddr *)&t_client_addr, &t_size);
        if (t_client_fd == -1) {
            perror("Failure to connect to client");
            continue;
        }

        struct sockaddr_in client_addr;
        socklen_t size = sizeof(client_addr);
        int client_fd = accept(normal_fd, (struct sockaddr *)&client_addr, &size);
        if (client_fd == -1) {
            perror("Failure to connect to client");
            continue;
        }
        std::cout << "Server connected with client!" << std::endl;

        auto handler = std::make_shared<ClientHandler>(client_fd, t_client_fd);
        handlers.push_back(handler);
        pool.enqueue([handler] {
            handler->receiveHandler();
        });

    }
    return 0;
}

//$<SERVERID>#<CLIENTID>#<LENGTH>#<Message>
void ClientHandler::parseMessages(const char* buffer) {
    std::string input(buffer);
    size_t start = 0;
    while (start < input.length()) {
        // Ensure message starts with '$'
        if (input[start] != '$') {
            break;  // Stop if no valid message starts
        }

        // Find '#' delimiters
        size_t pos1 = input.find('#', start + 1);
        size_t pos2 = input.find('#', pos1 + 1);
        size_t pos3 = input.find('#', pos2 + 1);

        // Validate all delimiters exist
        if (pos1 == std::string::npos || pos2 == std::string::npos || pos3 == std::string::npos) {
            break;  // Stop processing invalid messages
        }

        // Extract fields
        std::string serverIDStr = input.substr(start + 1, pos1 - start - 1);
        std::string clientIDStr = input.substr(pos1 + 1, pos2 - pos1 - 1);
        std::string lengthStr = input.substr(pos2 + 1, pos3 - pos2 - 1);

        // Convert serverID and length to integers
        int serverID, clientID, length;
        serverID = std::stoi(serverIDStr);
        clientID = std::stoi(clientIDStr);
        length = std::stoi(lengthStr);

        // Extract message
        size_t messageStart = pos3 + 1;
        if (messageStart + length > input.length()) {
            break;  // Stop if message length is incorrect
        }
        std::string message = input.substr(messageStart, length);

        // Move start to the next message
        start = messageStart + length;

        // Store parsed message in the map
        ParsedMessage parsed{serverID, clientID, length, message, true};
        messages[serverID].push(parsed);
    }
}

/********************* Client method implementations *********************/

ClientHandler::ClientHandler(int normal_fd, int terminate_fd) {
    this->task_count = 0;
    this->normal_fd = normal_fd;
    this->terminate_fd = terminate_fd;
    this->terminated_ids = set<int>();
}


/* Possible issues for last test:
When we send the initial ack, it could be getting mixed
Definitely add locks on the send
*/

void ClientHandler::receiveHandler() {
    ThreadPool pool(MAX_WORKERS);
    char * buffer = (char *)malloc(MAIN_SIZE);
    while (true) {
        memset(buffer, 0, MAIN_SIZE);
        int count = recv(normal_fd, buffer, MAIN_SIZE, 0);
        if (count == 0) {
            close(normal_fd);
            close(terminate_fd);
            break;
        }
        if (count < 0) {
            perror("recv");
            std::cout << "Error receiving from client! Please reconnect!" << std::endl;
            close(normal_fd);
            close(terminate_fd);
            break;
        }
        parseMessages(buffer);
        while (!messages[0].empty()) {
            int server_id = ++(this->task_count);
            ParsedMessage msg = messages[0].front();
            msg.serverID = server_id;

            pool.enqueue([this, msg] {
                runCommands(msg);
            });

            messages[0].pop();
        }
    }
}

// Make terminateHandler and run on separate port

// $<SERVERID>#<CLIENTID>#<LENGTH>#<Message>
int ClientHandler::sendMsg(ParsedMessage message) {
    std::string buffer_str = "$"
        + to_string(message.serverID) + "#"
        + to_string(message.clientID) + "#"
        + to_string(message.length) + "#"
        + message.message;

    int count = send(normal_fd, buffer_str.c_str(), buffer_str.size(), 0);

    if (count == -1) {
        std::cerr << "Error sending message!" << std::endl;
    }
    return count;
}


void ClientHandler::runCommands(ParsedMessage message) {
    int status = 0;
    string command = message.message.substr(0, message.message.find(" "));
    // make each command take in client id and server id so they know what to send and receive
    if (command == "get") status = get(message);
    else if (command == "put") status = put(message);
    else if (command == "delete") status = del(message);
    else if (command == "ls") status = ls(message);
    else if (command == "cd") status = cd(message);
    else if (command == "mkdir") status = makdir(message);
    else if (command == "pwd") status = pwd(message);
    else if (command == "terminate") status = terminate(message);
    else std::cout << "Invalid command received" << std::endl;
    if (status == -1) std::cout << "There was an error!" << std::endl;
    else if (status == -2) std::cout << "Task terminated!" << std::endl;

}

int ClientHandler::waitForAck(int serverID) {
    while (messages[serverID].empty()); // wait for ack
    messages[serverID].pop();
    return 0;
}

int ClientHandler::get(ParsedMessage message) {
    std::string file = message.message.substr(4, message.message.find(" ", 4));
    std::ifstream sendfile(file, std::ifstream::in); // File content enters stream as input
    if (sendfile.fail()) {
        return -1;
    }
    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    sendfile.seekg(0, sendfile.end);
    int length = sendfile.tellg();
    sendfile.seekg(0, sendfile.beg);

    message.message = std::to_string(length);
    message.length = message.message.size();
    sendMsg(message);
    waitForAck(message.serverID);

    char buffer[BUF_SIZE];
    while (!sendfile.eof()) {
        if (!terminated_ids.contains(message.serverID)) {
            sendfile.read(buffer, CHUNK_SIZE);
            int bytes_read = sendfile.gcount();

            message.message = string(buffer);
            message.length = bytes_read;
            sendMsg(message);
            waitForAck(message.serverID);

            memset(buffer, 0, BUF_SIZE);
        } else {
            sendfile.close();
            return -2;
        }
    }
    return 0;
}
int ClientHandler::put(ParsedMessage message) {
    std::string file = message.message.substr(4, message.message.find(" ", 4));
    std::string temp_file = file + ".temp";
    int tcopy = 0;
    std::filesystem::path temp_file_path = std::filesystem::current_path() / temp_file;
    while (std::filesystem::exists(temp_file_path)) {
        temp_file_path = std::filesystem::current_path() / (std::to_string(++tcopy) + temp_file);
    }

    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    std::ofstream recvfile(temp_file_path, std::ofstream::out); // File content enters stream as input

    if (recvfile.fail()) {
        std::cout << "Failure creating file" << std::endl;
        return -1;
    }

    int total_received = 0;

    while (messages[message.serverID].empty());
    message = messages[message.serverID].front();
    messages[message.serverID].pop();

    int file_size = stoi(message.message);

    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    char buffer[BUF_SIZE];
    while (total_received < file_size) {
        while (messages[message.serverID].empty()) {
            if (terminated_ids.contains(message.serverID)) break;
        }
        if (!terminated_ids.contains(message.serverID)) {
            message = messages[message.serverID].front();
            messages[message.serverID].pop();

            recvfile.write(message.message.c_str(), message.length);

            total_received += message.length;
            memset(buffer, 0, BUF_SIZE);
            message.message = "ack";
            message.length = 3;
            sendMsg(message);
        } else {
            std::remove(temp_file.c_str());
            recvfile.close();
            return -2;
        }
    }

    int copy = 0;
    std::filesystem::path file_path = std::filesystem::current_path() / file;
    while (std::filesystem::exists(file_path)) {
        file_path = std::filesystem::current_path() / (std::to_string(++copy) + file);
    }
    std::rename(temp_file_path.c_str(), file_path.c_str());
    recvfile.close();
    return 0;
}
int ClientHandler::del(ParsedMessage message) {
    std::string file = message.message.substr(7, message.message.find(" ", 7));

    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    std::string response;
    if (remove(file.c_str()) == 0) {
        response = "Successfully deleting file!";
    } else {
        response = "Error deleting file!";
    }

    message.message = response.c_str();
    message.length = message.message.size();

    sendMsg(message);
    return waitForAck(message.serverID);
}
int ClientHandler::ls(ParsedMessage message) {
    message.message = "ack";
    message.length = 3;
    sendMsg(message);
    std::string directories_str = "";
    for (const auto & entry : fs::directory_iterator(".")) {
        directories_str += (get_stem(entry) + " ");
    }
    if (directories_str.empty()) {
        directories_str = "No entries found!";
    }

    message.message = directories_str;
    message.length = directories_str.size();
    sendMsg(message);
    return waitForAck(message.serverID);
}

int ClientHandler::cd(ParsedMessage message) {
    std::string file = message.message.substr(3, message.message.find(" ", 3));

    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    std::string response;
    if (chdir(file.c_str()) == 0) {
        response = "Successfully changed directory!";
    } else {
        response = "Error changing directory!";
    }

    message.message = response;
    message.length = message.message.size();

    sendMsg(message);
    return waitForAck(message.serverID);
}
int ClientHandler::makdir(ParsedMessage message) {
    std::string directory = message.message.substr(6, message.message.find(" ", 6));
    std::string response;

    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    try {
        if (fs::create_directory(directory)) {
            response = "Success creating directory!";
        } else {
            response = "Directory already exists or could not be created!";
        }
    } catch (const std::exception &e) {
        response = "Error creating directory: " + std::string(e.what());
    }

    message.message = response;
    message.length = message.message.size();

    sendMsg(message);
    return waitForAck(message.serverID);
}

int ClientHandler::pwd(ParsedMessage message) {
    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    message.message = fs::current_path().string();
    message.length = message.message.size();
    sendMsg(message);
    return waitForAck(message.serverID);
}

int ClientHandler::terminate(ParsedMessage message) {
    int id = stoi(message.message.substr(10, message.message.find(" ", 10)));
    terminated_ids.insert(id);
    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}
