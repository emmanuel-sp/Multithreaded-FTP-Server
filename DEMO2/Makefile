# Compiler settings
CXX = g++
CXXFLAGS = -std=c++20 -Wall -g -pthread -gdwarf-4

# Executable names
SERVER_TARGET = myftpserver
CLIENT_TARGET = myftp

# Source files
SERVER_SRCS = myftpserver.cpp
CLIENT_SRCS = myftp.cpp

# Object files
SERVER_OBJS = $(SERVER_SRCS:.cpp=.o)
CLIENT_OBJS = $(CLIENT_SRCS:.cpp=.o)

# Default target: Build both server and client
all: $(SERVER_TARGET) $(CLIENT_TARGET)

# Rule to build the server executable
$(SERVER_TARGET): $(SERVER_OBJS)
	$(CXX) $(CXXFLAGS) $(SERVER_OBJS) -o $(SERVER_TARGET)
	mv $(SERVER_TARGET) SERVER/
# Rule to build the client executable
$(CLIENT_TARGET): $(CLIENT_OBJS)
	$(CXX) $(CXXFLAGS) $(CLIENT_OBJS) -o $(CLIENT_TARGET)
	cp $(CLIENT_TARGET) CLIENT1/
	mv $(CLIENT_TARGET) CLIENT2/

# Rule to build object files
%.o: %.cpp
	$(CXX) $(CXXFLAGS) -c $< -o $@

# Clean up target
clean:
	rm -f $(SERVER_TARGET) $(CLIENT_TARGET) $(SERVER_OBJS) $(CLIENT_OBJS)

cleanout:
	rm -f $(SERVER_OBJS) $(CLIENT_OBJS)

test:
	$(CXX) $(CXXFLAGS) test.cpp -o test
