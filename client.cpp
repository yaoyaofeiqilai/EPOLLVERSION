#include "mysocket.hpp"
using namespace std;
//客户端的心跳函数
void ClientSendHeatbeat(int fd,int& cnt)
{
    while(true)
    {
        string msg(5,0);
        msg[4]='H';
        send(fd,&msg[0],msg.size(),0);
        cout<<"心跳值为:"<<cnt<<endl;
        if(++cnt==5)
        {    
            cout<<"网络错误，与服务器断开连接"<<endl;
            exit(0);
        }
        this_thread::sleep_for(chrono::seconds(5));
    }
}
int main()
{
    //客户端函数
    string serverip="127.0.0.1";
    unsigned short port=5090;
    int fd=SocketCreateAndConnect(serverip,port);
    int heartcnt=0;
    thread t1(ClientRecv,fd,ref(heartcnt));
    thread t2(ClientSendHeatbeat,fd,ref(heartcnt));
    t1.detach();
    t2.detach();
    string msg;
    while(true)
    {
        cout<<"请输入要发送的消息:";
        getline(cin,msg);
        MsgSend(msg,fd);
        this_thread::sleep_for(chrono::microseconds(500));
    }
    close(fd);
    return 0;
}
