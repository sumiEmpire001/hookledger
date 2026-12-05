#include "hookledger/delivery_core.hpp"
#include <cassert>
int main(){hookledger::DeliveryCore d;assert(!d.enqueue(0,1));assert(d.enqueue(1,2));assert(d.enqueue(1,2));assert(d.claim(0,9,100,20));assert(!d.finish(0,8,110,true));assert(!d.finish(0,9,120,true));assert(d.finish(0,9,119,true));assert(d.replay(0));assert(d.claim(0,10,200,10));assert(d.finish(0,10,201,true));assert(d.replay(0));assert(d.replay(0));assert(d.replay(0));assert(!d.replay(0));}
