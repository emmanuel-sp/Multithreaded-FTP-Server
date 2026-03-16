#include <iostream>
#include <unistd.h>

int main() {

	int ppid = fork();
	if (ppid == 0) {
		std::cout << "Running the child process" << std::endl;
		execl("./myftpserver", "myftpserver", NULL);
	} else {
		std::cout << "Running the parent process" << std::endl;
	}
	return 0;
}
