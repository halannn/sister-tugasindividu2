import time

class Metrics:
    def __init__(self):
        self.rpc_sent = 0
        self.rpc_recv = 0
        self.last_heartbeat = {}

    def inc_sent(self): self.rpc_sent += 1
    def inc_recv(self): self.rpc_recv += 1
    def beat(self, peer): self.last_heartbeat[peer] = time.time()

metrics = Metrics()
