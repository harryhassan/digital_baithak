#include "../src/protocol.h"
#include "../src/sha256.h"
#include <assert.h>
#include <string.h>
int main(void){uint8_t wire[64],digest[32];char hex[65];size_t n=0;const uint8_t text[]="hello";DbPacket out={DB_CHAT_MSG,0x01020304,"A1B2C3D4",text,5},in;assert(db_packet_encode(&out,wire,sizeof(wire),&n));assert(n==25&&wire[0]==0xDB&&wire[2]==0&&wire[3]==5&&wire[4]==1&&wire[7]==4);assert(db_packet_decode(wire,n,&in));assert(in.type==DB_CHAT_MSG&&in.sequence==0x01020304&&in.payload_size==5&&!memcmp(in.payload,text,5));wire[0]=0;assert(!db_packet_decode(wire,n,&in));assert(db_sha256((const uint8_t*)"abc",3,digest));db_digest_hex(digest,hex);assert(!strcmp(hex,"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"));return 0;}
