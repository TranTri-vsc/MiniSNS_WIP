#include <iostream>
#include <memory>
#include <thread>
#include <vector>
#include <string>
#include <unistd.h>
#include <csignal>
#include <grpc++/grpc++.h>
#include "client.h"

#include "sns.grpc.pb.h"
using grpc::Channel;
using grpc::ClientContext;
using grpc::ClientReader;
using grpc::ClientReaderWriter;
using grpc::ClientWriter;
using grpc::Status;
using csce438::Message;
using csce438::ListReply;
using csce438::Request;
using csce438::Reply;
using csce438::SNSService;

void sig_ignore(int sig) {
  std::cout << "Signal caught " + sig;
}

Message MakeMessage(const std::string& username, const std::string& msg) {
  Message m;
  m.set_username(username);
  m.set_msg(msg);
  google::protobuf::Timestamp* timestamp = new google::protobuf::Timestamp();
  timestamp->set_seconds(time(NULL));
  timestamp->set_nanos(0);
  m.set_allocated_timestamp(timestamp);
  return m;
}


class Client : public IClient{
public:
  Client(const std::string& hname,
	 const std::string& uname,
	 const std::string& p)
    :hostname(hname), username(uname), port(p) {}

  
protected:
  virtual int connectTo();
  virtual IReply processCommand(std::string& input);
  virtual void processTimeline();

private:
  std::string hostname;
  std::string username;
  std::string port;
  
  // You can have an instance of the client stub
  // as a member variable.
  std::unique_ptr<SNSService::Stub> stub_;
  
  IReply Login();
  IReply List();
  IReply Follow(const std::string &username);
  IReply UnFollow(const std::string &username);
  void   Timeline(const std::string &username);
};


///////////////////////////////////////////////////////////
//
//////////////////////////////////////////////////////////
int Client::connectTo(){
  // ------------------------------------------------------------
  // In this function, you are supposed to create a stub so that
  // you call service methods in the processCommand/porcessTimeline
  // functions. That is, the stub should be accessible when you want
  // to call any service methods in those functions.
  // Please refer to gRpc tutorial how to create a stub.
  // ------------------------------------------------------------
    
///////////////////////////////////////////////////////////
// YOUR CODE HERE
//////////////////////////////////////////////////////////
  std::string server_addr = hostname + ":" + port;
  auto channel = grpc::CreateChannel(server_addr, grpc::InsecureChannelCredentials());
  stub_ = SNSService::NewStub(channel);

  // Perform login here so duplicate-login can be caught up front.
  IReply ire = Login();
  if (!ire.grpc_status.ok() || ire.comm_status != SUCCESS) {
    return -1;
  }
  
  return 1;

}

IReply Client::processCommand(std::string& input)
{
  // ------------------------------------------------------------
  // GUIDE 1:
  // In this function, you are supposed to parse the given input
  // command and create your own message so that you call an 
  // appropriate service method. The input command will be one
  // of the followings:
  //
  // FOLLOW <username>
  // UNFOLLOW <username>
  // LIST
  // TIMELINE
  // ------------------------------------------------------------
  
  // ------------------------------------------------------------
  // GUIDE 2:
  // Then, you should create a variable of IReply structure
  // provided by the client.h and initialize it according to
  // the result. Finally you can finish this function by returning
  // the IReply.
  // ------------------------------------------------------------
  
  
  // ------------------------------------------------------------
  // HINT: How to set the IReply?
  // Suppose you have "FOLLOW" service method for FOLLOW command,
  // IReply can be set as follow:
  // 
  //     // some codes for creating/initializing parameters for
  //     // service method
  //     IReply ire;
  //     grpc::Status status = stub_->FOLLOW(&context, /* some parameters */);
  //     ire.grpc_status = status;
  //     if (status.ok()) {
  //         ire.comm_status = SUCCESS;
  //     } else {
  //         ire.comm_status = FAILURE_NOT_EXISTS;
  //     }
  //      
  //      return ire;
  // 
  // IMPORTANT: 
  // For the command "LIST", you should set both "all_users" and 
  // "following_users" member variable of IReply.
  // ------------------------------------------------------------

  IReply ire;
    
  /*********
  YOUR CODE HERE
  **********/
  // Parse verb and (optional) argument
  std::istringstream iss(input);
  std::string cmd;
  iss >> cmd;
  std::string arg;
  std::getline(iss, arg);
  
  // trim leading space from arg
  if (!arg.empty() && arg[0] == ' ') arg.erase(0, 1);

  // Cast all commands (first word) to uppercase for case-insensitive compare
  std::string user_cmd = cmd;
  for (auto& c : user_cmd) {
    c = std::toupper(static_cast<unsigned char>(c));
  }

  if (user_cmd == "FOLLOW") {
    
    if (arg.empty()) { 
      ire.comm_status = FAILURE_INVALID; 
      return ire; 
    }
    return Follow(arg);

  } else if (user_cmd == "UNFOLLOW") {
    
    if (arg.empty()) {
      ire.comm_status = FAILURE_INVALID; 
      return ire; 
    }
    return UnFollow(arg);

  } else if (user_cmd == "LIST") {

    return List();

  } else if (user_cmd == "TIMELINE") {
    
    // Signal Succcess and return to client.cc
    // client.cc will call processTimeline() next
    ire.grpc_status = Status::OK;
    ire.comm_status = SUCCESS;
    return ire;

  } else {
    
    ire.grpc_status = Status(grpc::StatusCode::INVALID_ARGUMENT, "Unknown command");
    ire.comm_status = FAILURE_INVALID;
    return ire;

  }
}


void Client::processTimeline()
{
    Timeline(username);
}

// List Command
IReply Client::List() {

  IReply ire;

  /*********
  YOUR CODE HERE
  **********/
  ClientContext ctx;
  Request req;
  req.set_username(username);

  ListReply lrep;
  Status s = stub_->List(&ctx, req, &lrep);
  ire.grpc_status = s;

  if (s.ok()) {

    ire.comm_status = SUCCESS;
    // Populate IReply vectors
    ire.all_users.assign(lrep.all_users().begin(), lrep.all_users().end());
    ire.followers.assign(lrep.followers().begin(), lrep.followers().end());

  } else {

    ire.comm_status = FAILURE_UNKNOWN;

  }

  return ire;
}

// Follow Command        
IReply Client::Follow(const std::string& username2) {

  IReply ire; 
    
  /***
  YOUR CODE HERE
  ***/
  ClientContext ctx;
  Request req;
  Reply rep;
  req.set_username(username);

  // Clear current argument and set the new username to follow
  req.clear_arguments();
  req.add_arguments(username2);

  Status s = stub_->Follow(&ctx, req, &rep);
  ire.grpc_status = s;
  if (s.ok()) {

    const std::string msg = rep.msg();
    // Slide’s examples:
    if (msg == "Follow Successful") {

      ire.comm_status = SUCCESS;

    } else if (msg == "Input username already exists, command failed") {

      // self-follow attempt
      ire.comm_status = FAILURE_ALREADY_EXISTS;

    }
    else if (msg == "you have already joined" || msg == "ALREADY_FOLLOWING") {

      ire.comm_status = FAILURE_ALREADY_EXISTS;

    } else if (msg == "NO_SUCH_USER") {

      ire.comm_status = FAILURE_INVALID_USERNAME;

    } else if (msg == "INVALID") {

      ire.comm_status = FAILURE_INVALID;

    } else {

      // default OK-but-not-success text
      ire.comm_status = FAILURE_UNKNOWN;

    }
  
  } else {

    ire.comm_status = FAILURE_UNKNOWN;

  }

  return ire;
}

// UNFollow Command  
IReply Client::UnFollow(const std::string& username2) {

  IReply ire;

  /***
  YOUR CODE HERE
  ***/

  // Guard against self-unfollow
  if (username2 == username) {
    ire.grpc_status = Status::OK;
    ire.comm_status = FAILURE_INVALID_USERNAME; // prints "Command failed with invalid username"
    return ire;
  }

  ClientContext ctx;
  Request req;
  Reply rep;
  req.set_username(username);

  // IMPORTANT: arguments is a repeated string => use add_arguments()
  req.clear_arguments();
  req.add_arguments(username2);

  Status s = stub_->UnFollow(&ctx, req, &rep);
  ire.grpc_status = s;
  if (s.ok()) {
    const std::string msg = rep.msg();

    // Note: matches the test case with the status text from client.cc
    if (msg == "UnFollow Successful") {

      ire.comm_status = SUCCESS;

    } else if (msg == "You are not a follower" || msg == "NOT_FOLLOWING") {

      ire.comm_status = FAILURE_NOT_A_FOLLOWER;

    } else if (msg == "NO_SUCH_USER") {

      ire.comm_status = FAILURE_INVALID_USERNAME;

    } else if (msg == "INVALID") {

      ire.comm_status = FAILURE_INVALID;

    } else {

      ire.comm_status = FAILURE_UNKNOWN;

    }
  } else {

    ire.comm_status = FAILURE_UNKNOWN;

  }

  return ire;
}

// Login Command  
IReply Client::Login() {

  IReply ire;

  /***
   YOUR CODE HERE
  ***/

  ClientContext ctx;
  Request req;
  Reply rep;
  req.set_username(username);
  Status s = stub_->Login(&ctx, req, &rep);
  ire.grpc_status = s;
  
  // Guard against multiple logins
  if (s.ok()) {
    const std::string msg = rep.msg();
    if (msg == "you have already joined" || msg == "ALREADY_LOGGED_IN") {
      ire.comm_status = FAILURE_ALREADY_EXISTS;
    } else {
      // any other OK means connection succeeded
      ire.comm_status = SUCCESS;
    }
  } else {
    // RPC error
    ire.comm_status = FAILURE_UNKNOWN;
  }

  return ire;
}

// Timeline Command
void Client::Timeline(const std::string& username) {

  // ------------------------------------------------------------
  // In this function, you are supposed to get into timeline mode.
  // You may need to call a service method to communicate with
  // the server. Use getPostMessage/displayPostMessage functions 
  // in client.cc file for both getting and displaying messages 
  // in timeline mode.
  // ------------------------------------------------------------

  // ------------------------------------------------------------
  // IMPORTANT NOTICE:
  //
  // Once a user enter to timeline mode , there is no way
  // to command mode. You don't have to worry about this situation,
  // and you can terminate the client program by pressing
  // CTRL-C (SIGINT)
  // ------------------------------------------------------------
  
  /***
  YOUR CODE HERE
  ***/
  ClientContext ctx;
  std::unique_ptr<ClientReaderWriter<Message, Message>> stream(stub_->Timeline(&ctx));

  // Send an initial lightweight message so server knows our identity.
  // tsd.cc server code uses this to send us our initial timeline.
  Message hello = MakeMessage(username, "");
  stream->Write(hello);

  // Reader thread: print incoming posts immediately.
  std::thread reader([&](){
    Message incoming;
    while (stream->Read(&incoming)) {
      // Only display non-empty posts
      if (!incoming.msg().empty()) {
        time_t tt = static_cast<time_t>(incoming.timestamp().seconds());
        displayPostMessage(incoming.username(), incoming.msg(), tt);
      }
    }
  });

  // Writer loop: read from stdin and post
  while (true) {
    std::string text = getPostMessage();  // blocking read
    if (text.size() == 0 && !std::cin.good()) {
      // EOF on stdin
      stream->WritesDone();
      break;
    }
    if (!text.empty()) {
      Message m = MakeMessage(username, text);
      if (!stream->Write(m)) {
        break; // stream broken
      }
    }
  }

    reader.join();

}



//////////////////////////////////////////////
// Main Function
/////////////////////////////////////////////
int main(int argc, char** argv) {

  std::string hostname = "localhost";
  std::string username = "default";
  std::string port = "3010";
    
  int opt = 0;
  while ((opt = getopt(argc, argv, "h:u:p:")) != -1){
    switch(opt) {
    case 'h':
      hostname = optarg;break;
    case 'u':
      username = optarg;break;
    case 'p':
      port = optarg;break;
    default:
      std::cout << "Invalid Command Line Argument\n";
    }
  }
      
  std::cout << "Logging Initialized. Client starting...";
  
  Client myc(hostname, username, port);
  
  myc.run();
  
  return 0;
}
