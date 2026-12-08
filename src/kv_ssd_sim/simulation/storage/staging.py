"""Bounded restore staging at the file owner, held through the destination copy."""


class StagingPool:
    def __init__(self, clients, capacity, record, start_read):
        self.clients = clients
        self.capacity = capacity
        self.record = record
        self.start_read = start_read

    def acquire(self, transfer):
        obj = transfer.obj
        client = self.clients[transfer.owner]
        if client.staging_waiters or obj.size > self.capacity - client.restore_staging_bytes:
            self.record(
                "staging_wait",
                obj,
                transfer.origin,
                staging_client=transfer.owner,
                used_bytes=client.restore_staging_bytes,
            )
        client.staging_waiters.append(transfer)
        self._admit_staged_reads(transfer.owner)

    def try_promotion(self, obj, origin):
        # FileStorage::AllocateBatch reports allocation failure immediately.
        owner = origin["owner"]
        client = self.clients[owner]
        if obj.size > self.capacity - client.restore_staging_bytes:
            return False
        self._reserve(obj, origin, owner, "promotion_staging_reserve")
        return True

    def _reserve(self, obj, origin, owner, event):
        client = self.clients[owner]
        client.restore_staging_bytes += obj.size
        client.peak_restore_staging_bytes = max(
            client.peak_restore_staging_bytes, client.restore_staging_bytes
        )
        client.peak_staging_bytes = max(client.peak_staging_bytes, client.restore_staging_bytes)
        self.record(
            event, obj, origin, staging_client=owner, used_bytes=client.restore_staging_bytes
        )

    def release(self, transfer):
        self.release_at(transfer.obj, transfer.origin, transfer.owner, "staging_release")

    def release_at(self, obj, origin, owner, event):
        client = self.clients[owner]
        client.restore_staging_bytes -= obj.size
        self.record(
            event,
            obj,
            origin,
            staging_client=owner,
            used_bytes=client.restore_staging_bytes,
        )
        self._admit_staged_reads(owner)

    def busy(self):
        return any(c.restore_staging_bytes or c.staging_waiters for c in self.clients)

    def _admit_staged_reads(self, owner):
        client = self.clients[owner]
        while client.staging_waiters:
            transfer = client.staging_waiters[0]
            obj = transfer.obj
            if obj.size > self.capacity - client.restore_staging_bytes:
                break
            client.staging_waiters.popleft()
            self._reserve(obj, transfer.origin, owner, "staging_reserve")
            self.start_read(transfer)
