/*
 *
 * Copyright 2015, Google Inc.
 * All rights reserved.
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met:
 *
 *     * Redistributions of source code must retain the above copyright
 * notice, this list of conditions and the following disclaimer.
 *     * Redistributions in binary form must reproduce the above
 * copyright notice, this list of conditions and the following disclaimer
 * in the documentation and/or other materials provided with the
 * distribution.
 *     * Neither the name of Google Inc. nor the names of its
 * contributors may be used to endorse or promote products derived from
 * this software without specific prior written permission.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 *
 */

#include <ctime>

#include <google/protobuf/timestamp.pb.h>
#include <google/protobuf/duration.pb.h>

#include <fstream>
#include <iostream>
#include <memory>
#include <string>
#include <stdlib.h>
#include <unistd.h>
#include <google/protobuf/util/time_util.h>
#include <grpc++/grpc++.h>
#include<glog/logging.h>

#include <sys/types.h>   // *** EDIT: needed for ::mkdir
#include <sys/stat.h>   // *** EDIT: needed for ::mkdir
#define log(severity, msg) LOG(severity) << msg; google::FlushLogFiles(google::severity); 

#include "sns.grpc.pb.h"


using google::protobuf::Timestamp;
using google::protobuf::Duration;
using grpc::Server;
using grpc::ServerBuilder;
using grpc::ServerContext;
using grpc::ServerReader;
using grpc::ServerReaderWriter;
using grpc::ServerWriter;
using grpc::Status;
using csce438::Message;
using csce438::ListReply;
using csce438::Request;
using csce438::Reply;
using csce438::SNSService;


struct Client {
  std::string username;
  bool connected = true;
  int following_file_size = 0;
  std::vector<Client*> client_followers;
  std::vector<Client*> client_following;
  ServerReaderWriter<Message, Message>* stream = 0;
  bool operator==(const Client& c1) const{
    return (username == c1.username);
  }
};

//Vector that stores every client that has been created
std::vector<Client*> client_db;


class SNSServiceImpl final : public SNSService::Service {
  
  Status List(ServerContext* context, const Request* request, ListReply* list_reply) override {
    /*********
    YOUR CODE HERE
    **********/
    const std::string me = request->username();

    // c = client_db[request->username] (find-or-null)
    Client* self = nullptr;
    for (auto* c : client_db) {
      if (c->username == me) { self = c; break; }
    }

    // add users in client_db to list_reply
    for (auto* c : client_db) {
      list_reply->add_all_users(c->username);
    }

    // add (followers of c) to list_reply
    if (self) {
      for (auto* f : self->client_followers) {
        list_reply->add_followers(f->username);
      }
    }

    return Status::OK;
  }



  Status Follow(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    **********/
    const std::string u1 = request->username();
    if (request->arguments_size() < 1) {
      reply->set_msg("INVALID");
      return Status::OK;
    }

    const std::string u2 = request->arguments(0);

    if (u1 == u2) {
      reply->set_msg("Input username already exists, command failed");
      return Status::OK;
    }

    // getClient(u1), getClient(u2)  (find or create u1, require u2 to exist)
    auto get_or_create = [&](const std::string& u)->Client*{
      
      for (auto* c : client_db) {
        if (c->username == u) {
          return c;
        }
      }
      auto* c = new Client; c->username = u; 
      client_db.push_back(c); 

      return c;
    };

    auto find_only = [&](const std::string& u)->Client*{
      
      for (auto* c : client_db) {
        if (c->username == u) {
          return c;
        }
      }
      
      return nullptr;
    };

    Client* c1 = get_or_create(u1);
    Client* c2 = find_only(u2);
    if (!c2) {
      reply->set_msg("NO_SUCH_USER"); 
      return Status::OK; 
    }

    // prevent duplicates
    for (auto* f : c1->client_following) {
      if (f == c2) {
        reply->set_msg("you have already joined"); 
        return Status::OK;
      }
    }

    c1->client_following.push_back(c2);
    c2->client_followers.push_back(c1);
    reply->set_msg("Follow Successful");
    return Status::OK;
  }

  Status UnFollow(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    **********/
    const std::string u1 = request->username();
    if (request->arguments_size() < 1) {
      reply->set_msg("INVALID");
      return Status::OK;
    }
    const std::string u2 = request->arguments(0);

    // getClient(u1), getClient(u2)
    Client* c1 = nullptr; Client* c2 = nullptr;
    for (auto* c : client_db) {
      if (c->username == u1) {
        c1 = c; 
        break;
      }
    }

    for (auto* c : client_db) {
      if (c->username == u2) {
        c2 = c;
        break;
      }
    }

    if (!c1 || !c2) {
      reply->set_msg("NO_SUCH_USER");
      return Status::OK; 
    }

    // check relation
    auto it = std::find(c1->client_following.begin(), c1->client_following.end(), c2);
    if (it == c1->client_following.end()) {
      reply->set_msg("You are not a follower");
      return Status::OK;
    }

    // erase in both directions
    c1->client_following.erase(it);
    c2->client_followers.erase(std::remove(c2->client_followers.begin(),
                                          c2->client_followers.end(), c1),
                                          c2->client_followers.end());
    reply->set_msg("UnFollow Successful");
    return Status::OK;

  }

  // RPC Login
  Status Login(ServerContext* context, const Request* request, Reply* reply) override {

    /*********
    YOUR CODE HERE
    **********/
    const std::string user = request->username();
    if (user.empty()) {
      reply->set_msg("INVALID");
      return Status::OK; 
    }

    // c = getClient(request.username)
    // if (c.connected) -> failed, else -> succeeded
    for (auto* c : client_db) {

      if (c->username == user) {

        if (c->connected) {

          reply->set_msg("you have already joined");
          return Status::OK; 
          
        }

        c->connected = true;
        reply->set_msg("you have joined");
        return Status::OK;
      }
    }

    // first time user
    auto* c = new Client;
    c->username = user;
    c->connected = true;
    client_db.push_back(c);
    reply->set_msg("you have joined");
    return Status::OK;
  }

  Status Timeline(ServerContext* context, 
		ServerReaderWriter<Message, Message>* stream) override {

    /*********
    YOUR CODE HERE
    **********/

    /*
    * Lambda functions to assis the storing the messages to file
    */
    auto find_or_create = [&](const std::string& u)->Client*{
      for (auto* c : client_db) {
        if (c->username == u) 
          return c;
      }
      
      auto* c = new Client; 
      c->username = u; 
      client_db.push_back(c); 
      
      return c;
    };

    // Format file output lines in the required T/U/W format
    auto append_poster_log = [&](const Message& m){
      // poster’s own persistent log: <user>.txt
      std::ofstream outstream(m.username() + ".txt", std::ios::app);

      if (!outstream)
        return;

      time_t tt = (time_t)m.timestamp().seconds();
      struct tm* tmv = localtime(&tt);
      char buf[32];

      if (tmv) 
        strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", tmv);
      else // default if localtime fails
        snprintf(buf, sizeof(buf), "1970-01-01 00:00:00");

      outstream << "T " << buf << "\n";
      outstream << "U http://twitter.com/" << m.username() << "\n";
      outstream << "W " << m.msg() << "\n\n";
    };

    auto append_follower_feed = [&](const std::string& follower, const Message& m){
      // follower’s feed persistence: <follower>_following.txt
      std::ofstream outstream(follower + "_following.txt", std::ios::app);
      
      if (!outstream) 
        return;
      
      time_t tt = (time_t)m.timestamp().seconds();
      struct tm* tmv = localtime(&tt);
      char buf[32];

      if (tmv) 
        strftime(buf, sizeof(buf), "%Y-%m-%d %H:%M:%S", tmv);
      else 
        snprintf(buf, sizeof(buf), "1970-01-01 00:00:00");

      
      outstream << "T " << buf << "\n";
      outstream << "U http://twitter.com/" << m.username() << "\n";
      outstream << "W " << m.msg() << "\n\n";
    };

    // Utility: read last 20 logical posts (T/U/W blocks) from <user>_following.txt
    auto send_last20_from_feed = [&](const std::string& user){
      const std::string path = user + "_following.txt";
      std::ifstream ifs(path);
      
      if (!ifs) 
        return;  // no prior feed
      
        // Collect whole file and then parse blocks; simplest: keep all lines, then emit last 20 W-lines as Messages
      std::string line;
      struct Block { std::string T, U, W; };
      std::vector<Block> blocks; Block cur;
      int state = 0; // 0 T, 1 U, 2 W, 3 empty
      
      while (std::getline(ifs, line)) {
        if (state == 0 && line.rfind("T ",0)==0) {
          cur = Block{}; cur.T = line.substr(2); state = 1; 
        } else if (state == 1 && line.rfind("U ",0)==0) {
          cur.U = line.substr(2); state = 2; 
        } else if (state == 2 && line.rfind("W ",0)==0) {
          cur.W = line.substr(2); state = 3;
        } else if (state == 3 && line.empty()) { 
          blocks.push_back(cur); state = 0; 
        }
      }
      
      if (state == 3) blocks.push_back(cur); // in case file doesn’t end with an empty line

      // Take last 20
      size_t start = (blocks.size() > 20) ? (blocks.size() - 20) : 0;
      for (size_t i = start; i < blocks.size(); ++i) {
        Message m;
        // username from U line (after last '/')
        std::string uline = blocks[i].U;
        auto pos = uline.find_last_of('/');
        m.set_username(pos==std::string::npos ? user : uline.substr(pos+1));
        m.set_msg(blocks[i].W);
        
        // approximate timestamp by parsing T string (optional: omit or leave 0 if you don’t need exact times here)
        google::protobuf::Timestamp* ts = new google::protobuf::Timestamp();
        ts->set_seconds(time(NULL)); 
        ts->set_nanos(0); // simple now()
        m.set_allocated_timestamp(ts);
        stream->Write(m);
      }
    };

    /*
    * Main timeline processing loop
    * - on first read, set up client stream and send last 20 posts from feed
    * - on subsequent reads, persist post and broadcast to followers
    */

    // First, expect reads from the client
    Message m;
    bool first_read = true;
    std::string current_user;

    while (stream->Read(&m)) {
      if (first_read) {
        current_user = m.username();
        Client* self = find_or_create(current_user);
        self->stream = stream;

        // On first entry to TIMELINE, send the last 20 posts from this user’s feed file
        send_last20_from_feed(current_user);
        first_read = false;
      }

      // If this is just an initial hello (empty text), skip persistence/broadcast
      if (m.msg().empty()) continue;

      // Ensure timestamp present
      if (!m.has_timestamp()) {
        auto* ts = m.mutable_timestamp();
        ts->set_seconds(time(NULL));
        ts->set_nanos(0);
      }

      // Append to poster’s own log
      append_poster_log(m);

      // Broadcast to followers and append to their feed files
      Client* poster = find_or_create(m.username());
      for (auto* f : poster->client_followers) {
        append_follower_feed(f->username, m);
        if (f->stream) {
          f->stream->Write(m);
        }
      }
    }

    // detach stream on end
    if (!current_user.empty()) {
      for (auto* c : client_db) if (c->username == current_user && c->stream == stream) c->stream = nullptr;
    }

    return Status::OK;
    }

};

void RunServer(std::string port_no) {
  std::string server_address = "0.0.0.0:"+port_no;
  SNSServiceImpl service;

  ServerBuilder builder;
  builder.AddListeningPort(server_address, grpc::InsecureServerCredentials());
  builder.RegisterService(&service);
  std::unique_ptr<Server> server(builder.BuildAndStart());
  std::cout << "Server listening on " << server_address << std::endl;
  log(INFO, "Server listening on "+server_address);

  server->Wait();
}

int main(int argc, char** argv) {

  std::string port = "3010";
  
  int opt = 0;
  while ((opt = getopt(argc, argv, "p:")) != -1){
    switch(opt) {
      case 'p':
          port = optarg;break;
      default:
	  std::cerr << "Invalid Command Line Argument\n";
    }
  }
  
  std::string log_file_name = std::string("server-") + port;
  google::InitGoogleLogging(log_file_name.c_str());
  log(INFO, "Logging Initialized. Server starting...");
  RunServer(port);

  return 0;
}
