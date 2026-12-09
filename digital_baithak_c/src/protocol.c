#include "protocol.h"
#include <string.h>
static void put32(uint8_t *p, uint32_t v) { p[0]=(uint8_t)(v>>24); p[1]=(uint8_t)(v>>16); p[2]=(uint8_t)(v>>8); p[3]=(uint8_t)v; }
static uint32_t get32(const uint8_t *p) { return ((uint32_t)p[0]<<24)|((uint32_t)p[1]<<16)|((uint32_t)p[2]<<8)|p[3]; }
int db_packet_encode(const DbPacket *p, uint8_t *out, size_t cap, size_t *written) {
    size_t idlen; if (!p || !out || !written || p->type<DB_JOIN || p->type>DB_PRIVATE_MSG || p->payload_size>DB_MAX_DATAGRAM-DB_HEADER_SIZE || cap<DB_HEADER_SIZE+p->payload_size || (!p->payload && p->payload_size)) return 0;
    idlen=strlen(p->sender); if(idlen>8) idlen=8; memset(out,0,DB_HEADER_SIZE); out[0]=DB_MAGIC; out[1]=DB_VERSION; out[2]=(uint8_t)(p->type>>8); out[3]=(uint8_t)p->type; put32(out+4,p->sequence); put32(out+8,p->payload_size); memcpy(out+12,p->sender,idlen); if(p->payload_size) memcpy(out+20,p->payload,p->payload_size); *written=20+p->payload_size; return 1;
}
int db_packet_decode(const uint8_t *in, size_t size, DbPacket *p) {
    uint16_t type; uint32_t payload; if(!in||!p||size<20||size>DB_MAX_DATAGRAM||in[0]!=DB_MAGIC||in[1]!=DB_VERSION)return 0; type=(uint16_t)(((uint16_t)in[2]<<8)|in[3]); payload=get32(in+8); if(type<DB_JOIN||type>DB_PRIVATE_MSG||payload!=size-20)return 0; memset(p,0,sizeof(*p)); p->type=type; p->sequence=get32(in+4); memcpy(p->sender,in+12,8); p->sender[8]='\0'; p->payload=in+20; p->payload_size=payload; return 1;
}
uint32_t db_next_sequence(uint32_t *s) { if(!s)return 0; ++*s; if(!*s)++*s; return *s; }
