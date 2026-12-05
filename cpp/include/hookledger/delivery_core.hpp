#pragma once
#include <cstddef>
#include <cstdint>
namespace hookledger {
struct Delivery {uint32_t event;uint32_t subscriber;uint32_t token;uint32_t deadline;uint8_t attempts;uint8_t replays;bool active;bool done;};
class DeliveryCore {
 Delivery rows_[32];
public:
 DeliveryCore(){for(size_t i=0;i<32;++i)rows_[i]=Delivery{0,0,0,0,0,0,false,false};}
 bool enqueue(uint32_t event,uint32_t subscriber){if(!event||!subscriber)return false;for(size_t i=0;i<32;++i)if(rows_[i].event==event&&rows_[i].subscriber==subscriber)return true;for(size_t i=0;i<32;++i)if(!rows_[i].event){rows_[i]=Delivery{event,subscriber,0,0,0,0,false,false};return true;}return false;}
 bool claim(size_t i,uint32_t token,uint32_t now,uint32_t ttl){if(i>=32||!token||!ttl||ttl>=0x80000000u)return false;Delivery&r=rows_[i];if(!r.event||r.done||r.attempts>=3)return false;if(r.active&&uint32_t(now-r.deadline)>=0x80000000u)return false;if(r.active&&uint32_t(now-r.deadline)<0x80000000u&&uint32_t(now-r.deadline)!=0)return false;r.active=true;r.token=token;r.deadline=now+ttl;++r.attempts;return true;}
 bool finish(size_t i,uint32_t token,uint32_t now,bool success){if(i>=32||!token)return false;Delivery&r=rows_[i];if(!r.active||r.token!=token||uint32_t(now-r.deadline)<0x80000000u)return false;r.active=false;if(success)r.done=true;return true;}
 bool replay(size_t i){if(i>=32)return false;Delivery&r=rows_[i];if(!r.event||!r.done||r.replays>=3)return false;r.done=false;r.attempts=0;++r.replays;return true;}
};
}
