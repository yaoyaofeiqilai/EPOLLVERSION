#include "mysocket.hpp"
using namespace std;

//服务器的心跳函数
int main()
{
    string serverip="127.0.0.1";
    unsigned short listenport=5090;
    //创建并绑定端口
    int listenfd=SocketCreateAndBind(serverip,listenport);
    if(listenfd==-1)
    {
        cout<<"创建端口失败！"<<endl;
        exit(0);
    }
    //设置fd成非阻塞模式
    if(-1==SetSocketUnblock(listenfd))
    {
        cout<<"设置非阻塞失败"<<endl;
        exit(0);
    }
    //启动服务器
    ServerBegin(listenfd);
    return 0;
}