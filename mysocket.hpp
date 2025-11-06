#ifndef MYSOCKET_HPP
#define MYSOCKET_HPP

#include <arpa/inet.h>
#include <unistd.h>
#include <iostream>
#include <string>
#include <sys/epoll.h>
#include <sys/errno.h>
#include <fcntl.h>
#include <cstring>
#include <thread>
#include <chrono>
#include <fstream>
#include <unordered_map>
#include <memory>
using namespace std;

enum MsgType
{
    HeartMsg = 'H',
    TextMsg = 'T',
    FileMsg = 'F'
};

void ServerSendHearbeat(int epfd, shared_ptr<unordered_map<int, int>> heartbeatMapPtr)
{
    while (true)
    {
        string msg(5, 0);
        msg[4] = 'H';
        for (auto &cfd : (*heartbeatMapPtr))
        {
            cout << "心跳检测，客户端fd:" << cfd.first << ",心跳值:" << cfd.second << endl;
            if (cfd.second++ == 5)
            {
                // 回收相关资源
                cout<<"客户端fd:"<<cfd.first<<"断开连接"<<endl;
                close(cfd.first);
                heartbeatMapPtr->erase(heartbeatMapPtr->find(cfd.first)); // 删除心跳表中信息
                epoll_ctl(epfd, EPOLL_CTL_DEL, cfd.first, NULL);
            }
            send(cfd.first, &msg[0], msg.size(), 0);   
        }
        this_thread::sleep_for(chrono::seconds(5));
    }
}

int SocketCreateAndBind(string ipstr, unsigned short port)
{
    // 创建socket
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1)
    {
        cout << "创建socket失败" << endl;
        return -1;
    }
    // 设置成端口复用
    int opt = 1;
    setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));
    // 绑定ip和端口
    sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, ipstr.c_str(), &addr.sin_addr.s_addr);
    // 绑定端口和ip
    if (bind(fd, (sockaddr *)&addr, sizeof(addr)) == -1)
    {
        cout << "band出错" << endl;
        return -1;
    }
    return fd;
}

int SocketCreateAndConnect(string ipstr, unsigned short port)
{
    // 创建socket
    int fd = socket(AF_INET, SOCK_STREAM, 0);
    if (fd == -1)
    {
        cout << "创建socket失败" << endl;
        return -1;
    }
    // 绑定服务器的ip和端口
    sockaddr_in addr;
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    inet_pton(AF_INET, ipstr.c_str(), &addr.sin_addr.s_addr);

    if (connect(fd, (sockaddr *)&addr, sizeof(addr)) == -1)
    {
        cout << "连接服务器失败" << endl;
        return -1;
    }
    else
    {
        cout << "成功连接服务器" << endl;
        return fd;
    }
}

int SetSocketUnblock(int fd) // 设置成非阻塞模式
{
    // 重新设置属性
    int flag = fcntl(fd, F_GETFL);
    flag |= O_NONBLOCK;
    return fcntl(fd, F_SETFL, flag);
}

void ListenHandler(int listendfd, int epfd, shared_ptr<unordered_map<int, int>> heartbeatMapPtr) // listenfd的处理函数，处理新的连接的建立
{
    epoll_event ev;
    ev.events = EPOLLIN | EPOLLET; // 监听读缓冲区和设置边缘触发模式
    while (true)
    {
        int clientfd = accept(listendfd, NULL, NULL);
        if (clientfd == -1)
        {
            if (errno = EAGAIN || errno == EWOULDBLOCK) // 判断是否将数据读取完毕
            {
                break;
            }
            else
            {
                perror("accept连接错误");
                continue;
            }
        }
        else
        {
            // 建立新的连接
            ev.data.fd = clientfd;
            // 设置clientfd为非阻塞属性
            if (-1 == SetSocketUnblock(clientfd))
            {
                cout << "ListenHandler非阻塞属性设置失败" << endl;
                continue;
            }
            if (epoll_ctl(epfd, EPOLL_CTL_ADD, clientfd, &ev))
            {
                cout << "ListenHandler函数添加epoll节点失败" << endl;
                continue;
            }
            // 加入心跳检测表
            (*heartbeatMapPtr)[clientfd] = 0;
            cout << heartbeatMapPtr->size() << endl;
            cout << "客户端" << clientfd << ":连接成功" << endl;
        }
    }
}

int MsgSend(string msg, int fd)
{
    // 获取发送字节的长度
    int length = msg.size();
    length = htonl(length);
    string head(5, '0');
    memcpy(&head[0], &length, sizeof(length));
    head[4] = 'T';
    msg = head + msg;
    int cnt = msg.size(); // 总共要发送cnt个数据
    while (cnt)
    {
        int num = send(fd, &msg[0], msg.size(), 0);
        if (num == -1)
        {
            perror("发送失败");
            return -1;
        }
        else
        {
            cnt -= num;
            msg = msg.substr(num);
        }
    }
    return length;
}

int MsgRecv(int fd, int length, string &msg)
{
    msg.resize(length); // 这里使用resize不使用reserve的原因是，
                        // reserver预留空间但size==0,同时recv是直接对内存操作，string并不知道数据已更改
                        // 此时size依旧为0，而string中的‘<<’依赖于size，所以用reserve输出结果为空
    int index = 0;
    while (length)
    {
        int cnt = recv(fd, &msg[index], length, 0);
        if (cnt == -1)
        {
            perror("接收失败");
            return -1;
        }
        else if (cnt == 0)
        {
            cout << "用户断开连接" << endl;
            return 0;
        }
        else
        {
            index += cnt;
            length -= cnt;
        }
    }
    return index + 1;
}

void MsgHandler(int clientfd, int epfd,shared_ptr<unordered_map<int, int>> heartbeatMapPtr)
{
    while (true)
    {
        int length;
        int res = recv(clientfd, (char *)&length, sizeof(length), 0);
        if (res == -1)
        {
            if (errno == EAGAIN || errno == EWOULDBLOCK)
            {
                // cout << "数据接收完成" << endl;
                return;
            }
            perror("接收消息头失败");
            return;
        }
        else if (res == 0)
        {
            cout << "用户断开连接111" << endl;
            //回收相关资源
            close(clientfd);
            heartbeatMapPtr->erase(heartbeatMapPtr->find(clientfd)); // 删除心跳表中信息
            epoll_ctl(epfd, EPOLL_CTL_DEL, clientfd, NULL);
            return;
        }
        length = ntohl(length);
        char type;
        recv(clientfd, &type, 1, 0);
        if (type == HeartMsg)
        {
            (*heartbeatMapPtr)[clientfd] = 0;
            continue;
        }
        string msg;
        MsgRecv(clientfd, length, msg);
        cout << "接收到客户端fd" << clientfd << "的消息" << msg << endl;
        MsgSend(msg, clientfd);
    }
}

void ServerBegin(int listenfd)
{
    // 开始监听
    listen(listenfd, 1024); // 最多一次监听1024个请求
    // 注册epoll
    int epfd = epoll_create(10); // 这里参数大于1即可
    if (epfd == -1)
    {
        cout << "epoll注册失败" << endl;
        exit(0);
    }
    // 添加监听的fd
    epoll_event ev;
    ev.events = EPOLLIN | EPOLLET; // 委托监听读缓冲区，并设置成边缘触发模式
    ev.data.fd = listenfd;
    if (-1 == epoll_ctl(epfd, EPOLL_CTL_ADD, listenfd, &ev))
    {
        cout << "epoll添加节点失败" << endl;
    }

    // 开启心跳检测
    auto heartbeatMapPtr = make_shared<unordered_map<int, int>>();
    thread hbthread(ServerSendHearbeat, epfd, heartbeatMapPtr);
    hbthread.detach();
    cout << "--------服务器已启动----------" << endl;
    epoll_event evs[1024];
    int size = sizeof(evs) / sizeof(evs[0]);
    // 循环监听
    while (true)
    {
        int cnt = epoll_wait(epfd, evs, size, -1);
        for (int i = 0; i < cnt; i++)
        {
            int curfd = evs[i].data.fd;
            if (curfd == listenfd) // 是否是监听的socket
            {
                thread tip(ListenHandler, listenfd, epfd,heartbeatMapPtr); // 处理连接函数
                tip.detach();
            }
            else
            {
                thread tip(MsgHandler, curfd, epfd,heartbeatMapPtr); // 信息处理函数
                tip.detach();
            }
        }
    }
}
// 客户端接收信息的函数
void ClientRecv(int fd, int &heartcnt)
{
    while (true)
    {
        int length;
        int res = recv(fd, (char *)&length, sizeof(length), 0);
        if (res == -1)
        {
            perror("接收消息头失败");
            return;
        }
        else if (res == 0)
        {
            cout << "与服务器断开连接" << endl;
            close(fd);
            exit(0);
        }
        length = ntohl(length);
        string msg;
        char type;
        recv(fd, &type, 1, 0);
        if (type == HeartMsg)
        {
            heartcnt = 0;
            continue;
        }
        MsgRecv(fd, length, msg);
        cout << "接收到服务器的消息" << msg << endl;
    }
}

#endif