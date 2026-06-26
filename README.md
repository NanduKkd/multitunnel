## About
This is an http tunnel - supports all kind of TCP/IP connections

## Working

                                          +---------------+
[Local Server 1] <-> [Tunnel Client] <->  |               |  <-> [Client connects to local server 1]
                                          | Tunnel Server |
[Local Server 2] <-> [Tunnel Client] <->  |               |  <-> [Client connects to local server 2]
                                          +---------------+


## How it works
* Every local server has a tunnel client
* Every tunnel client has an id registered with the tunnel server
* The clients can connect to that local server using the address [tunnel-client-id].[domain]
* The tunnel server chooses the tunnel client to redirect the connections and packets to using the subdomain
* The tunnel server creates a connection id for every client connected, and informs this to the respective tunnel client
* The tunnel client creates and maintains a connection with the local server and assigns it to the connection id
* All the packets sent from the client are marked with the connection id and sent to the tunnel client, then the tunnel client sends them through the connection id ot the local server, and wise versa
* When local server closes the connection, the tunnel client also closes that specific connection. Same when client closes the connection.


## Backpressure handling
* While sending data from client to local server:
    * if tunnel server to tunnel client connection is slow, request from client to tunnel server is paused
    * if tunnel client to local server connection is slow, tunnel client sends PAUSE signal to tunnel server, and request from client to tunnel server is paused
* Vice-versa for sending data from local server to client
