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
#define CURSOR_SAVE "\033[s"    // Save cursor position
#define CURSOR_RESTORE "\033[u" // Restore saved cursor position
#define CLEAR_LINE "\033[K"     // Clear the line from cursor to end
#define BUF_SIZE 1024
#define CHUNK_SIZE 512
#define MAIN_SIZE 4096 * 2
#define MAX_WORKERS 4

namespace fs = std::filesystem;

std::string get_stem(const fs::path& p) { return fs::path(p.string()).filename(); }
std::mutex server_mtx;
std::atomic<bool> quitFlag{false};

struct ParsedMessage {
    int serverID;
    int clientID;
    int length;
    std::string message;
    bool valid;
};

class TaskHandler {
    public:
        int normal_fd;
        int terminate_fd;
        int task_count;
        std::set<int> terminated_ids;
        std::map<int, std::queue<ParsedMessage>> messages;
        TaskHandler(int normal_fd, int terminate_fd);
        void receiveHandler();
        void parseMessages(const char * buffer);
        void runCommand(ParsedMessage message);
        int waitForAck(int clientID);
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


int connectToServer(int port) {
    int server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == -1) {
        std::cerr << "Error creating socket!" << std::endl;
        exit(EXIT_FAILURE);
    }
    struct sockaddr_in socket_addr;
    socket_addr.sin_family = AF_INET;
    socket_addr.sin_port = htons(port);
    inet_pton(AF_INET, SERVER_IP, &socket_addr.sin_addr);

    if (connect(server_fd, (struct sockaddr*)&socket_addr, sizeof(socket_addr)) == -1) {
        std::cerr << "Error connecting to server!" << std::endl;
        close(server_fd);
        exit(EXIT_FAILURE);
    }
    return server_fd;
}

std::mutex cout_mutex;

void print_message(const std::string& msg) {
    {
    std::lock_guard<std::mutex> lock(cout_mutex);
    std::cout << CURSOR_RESTORE << msg << std::endl;;
    std::cout << CURSOR_SAVE << std::flush;
    }
}


int main(int argc, char * argv[]) {
    if (argc < 3) {
        std::cout << "Please enter both ports" << std::endl;
    }
    int normal_fd = connectToServer(atoi(argv[1]));
    int terminate_fd = connectToServer(atoi(argv[2]));

    ThreadPool pool(MAX_WORKERS);
    TaskHandler taskHandler(normal_fd, terminate_fd);
    pool.enqueue([&taskHandler] {
        taskHandler.receiveHandler();
    });
    while (true) {
        std::string message;
        // std::cout << "myftp>";
        // std::getline(std::cin >> std::ws, message);
        {
            std::lock_guard<std::mutex> lock(cout_mutex);
            std::cout << "myftp>" << std::flush;
        }
        std::getline(std::cin >> std::ws, message);
        std::cout << CURSOR_SAVE << std::flush;

        //std::getline(std::cin, message);

        int client_id = ++(taskHandler.task_count);

        ParsedMessage msg = {0, client_id, (int)message.size(), message, true};
        if (message.substr(0, message.find(" ")) == "quit") break;
        if (message.substr(0, message.find(" ")) == "terminate") {
            int id = stoi(message.substr(10, message.find(" ", 10)));
            taskHandler.terminated_ids.insert(id);
            std::string buffer_str = "$"
            + to_string(0) + "#"
            + to_string(client_id) + "#"
            + to_string(message.size()) + "#"
            + message;

            send(terminate_fd, buffer_str.c_str(), buffer_str.size(), 0);
        } else {
            if (message.find("&") != message.size() - 1) {
                taskHandler.runCommand(msg);
            } else {
                msg.message = message.substr(0, message.size() - 2);
                msg.length = msg.message.size();
                pool.enqueue([&taskHandler, msg] {
                    taskHandler.runCommand(msg);
                    std::cout << CURSOR_RESTORE << "myftp>" << std::flush;
                });
            }
        }
    }

    close(normal_fd);
    close(terminate_fd);

    quitFlag = true;
    exit(0);
    return 0;
}

//$<SERVERID>#<CLIENTID>#<LENGTH>#<Message>
void TaskHandler::parseMessages(const char* buffer) {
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
        messages[clientID].push(parsed);
    }
}


TaskHandler::TaskHandler(int normal_fd, int terminate_fd) {
    this->task_count = 0;
    this->normal_fd = normal_fd;
    this->terminate_fd = terminate_fd;
    this->terminated_ids = set<int>();
}

void TaskHandler::receiveHandler() {
    char * buffer = (char *)malloc(MAIN_SIZE);
    while (true) {
        memset(buffer, 0, MAIN_SIZE);
        int count = recv(normal_fd, buffer, MAIN_SIZE, 0);
        if (count == 0) {
            print_message("Closing connections!");
            close(normal_fd);
            close(terminate_fd);
            break;
        }
        if (count < 0) {
            //std::cout << "Error receiving from server! Please reconnect!" << std::endl;
            close(normal_fd);
            close(terminate_fd);
            break;
        }

        parseMessages(buffer);

    }
    free(buffer); // Free the allocated memory
    close(normal_fd); // Close the socket
    close(terminate_fd); // Close the terminate socket
}


// $<SERVERID>#<CLIENTID>#<LENGTH>#<Message>
int TaskHandler::sendMsg(ParsedMessage message) {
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


void TaskHandler::runCommand(ParsedMessage message) {
    sendMsg(message);
    int status = 0;
    string command = message.message.substr(0, message.message.find(" "));
    if (command == "get") status = get(message);
    else if (command == "put") status = put(message);
    else if (command == "delete") status = del(message);
    else if (command == "ls") status = ls(message);
    else if (command == "cd") status = cd(message);
    else if (command == "mkdir") status = makdir(message);
    else if (command == "pwd") status = pwd(message);
    else if (command == "terminate") status = terminate(message);
    else print_message("Invalid command received");
    if (status == -1) print_message("There was an error!");
    else if (status == -2) print_message("Task terminated!");

}

int TaskHandler::waitForAck(int clientID) {
    while (messages[clientID].empty()); // wait for ack
    ParsedMessage m = messages[clientID].front();
    messages[clientID].pop();
    return m.serverID;
}

int TaskHandler::get(ParsedMessage message) {
    std::string file = message.message.substr(4, message.message.find(" ", 4));
    std::string temp_file = file + ".temp";
    int tcopy = 0;
    std::filesystem::path temp_file_path = std::filesystem::current_path() / temp_file;
    while (std::filesystem::exists(temp_file_path)) {
        temp_file_path = std::filesystem::current_path() / (std::to_string(++tcopy) + temp_file);
    }

    std::ofstream recvfile(temp_file_path, std::ofstream::out); // File content enters stream as input

    waitForAck(message.clientID);

    if (recvfile.fail()) {
        print_message("Failure creating file");
        return -1;
    }

    int total_received = 0;

    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message("CommandID: " + to_string(message.serverID));
    int file_size = stoi(message.message);
    message.message = "ack";
    message.length = 3;
    sendMsg(message);

    char buffer[BUF_SIZE];
    while (total_received < file_size) {
        while (messages[message.clientID].empty()) {
            if (terminated_ids.contains(message.clientID)) break;
        }
        if (!terminated_ids.contains(message.serverID)) {
            message = messages[message.clientID].front();
            messages[message.clientID].pop();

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

int TaskHandler::put(ParsedMessage message) {
    std::string file = message.message.substr(4, message.message.find(" ", 4));
    std::ifstream sendfile(file, std::ifstream::in); // File content enters stream as input
    if (sendfile.fail()) {
        return -1;
    }
    message.serverID = waitForAck(message.clientID);

    sendfile.seekg(0, sendfile.end);
    int length = sendfile.tellg();
    sendfile.seekg(0, sendfile.beg);

    message.message = std::to_string(length);
    message.length = message.message.size();
    sendMsg(message);
    waitForAck(message.clientID);

    print_message("CommandID: " + to_string(message.serverID));


    char buffer[BUF_SIZE];
    while (!sendfile.eof()) {
        if (!terminated_ids.contains(message.serverID)) {
            sendfile.read(buffer, CHUNK_SIZE);
            int bytes_read = sendfile.gcount();

            message.message = string(buffer);
            message.length = bytes_read;
            sendMsg(message);
            waitForAck(message.clientID);

            memset(buffer, 0, BUF_SIZE);
        } else {
            sendfile.close();
            return -2;
        }
    }
    return 0;
}

int TaskHandler::del(ParsedMessage message) {
    waitForAck(message.clientID);

    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message(message.message);

    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}
int TaskHandler::ls(ParsedMessage message) {
    waitForAck(message.clientID);
    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message(message.message);

    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}

int TaskHandler::cd(ParsedMessage message) {
    waitForAck(message.clientID);

    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message(message.message);

    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}
int TaskHandler::makdir(ParsedMessage message) {
    waitForAck(message.clientID);

    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message(message.message);

    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}

int TaskHandler::pwd(ParsedMessage message) {
    waitForAck(message.clientID);

    while (messages[message.clientID].empty());
    message = messages[message.clientID].front();
    messages[message.clientID].pop();

    print_message(message.message);

    message.message = "ack";
    message.length = 3;
    return sendMsg(message);
}

int TaskHandler::terminate(ParsedMessage message) {
    int id = stoi(message.message.substr(10, message.message.find(" ", 10)));
    terminated_ids.insert(id);
    return waitForAck(message.serverID);
}
