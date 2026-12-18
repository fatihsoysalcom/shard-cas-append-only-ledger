import hashlib
import json
import time

class LedgerEntry:
    def __init__(self, timestamp, transaction_data, previous_hash):
        self.timestamp = timestamp
        self.transaction_data = transaction_data
        self.previous_hash = previous_hash

    def calculate_hash(self):
        entry_string = f"{self.timestamp}{json.dumps(self.transaction_data, sort_keys=True)}{self.previous_hash}"
        return hashlib.sha256(entry_string.encode()).hexdigest()

class Shard:
    def __init__(self, shard_id):
        self.shard_id = shard_id
        self.ledger = []
        self.current_state = {}
        # Initialize with a genesis block
        genesis_entry = LedgerEntry(time.time(), {'genesis': True}, '0')
        self.ledger.append(genesis_entry)
        self.current_state[f'shard_{shard_id}_balance'] = 0 # Example state

    def append_transaction(self, transaction_data):
        # Simulate CAS: Check if the state is as expected before appending
        # In a real system, this would involve a more robust CAS mechanism
        # For this example, we assume the state is consistent if no concurrent writes happen
        # that we are not simulating.
        previous_hash = self.ledger[-1].calculate_hash()
        new_entry = LedgerEntry(time.time(), transaction_data, previous_hash)
        self.ledger.append(new_entry)
        
        # Update state based on transaction_data (simplified)
        # This is where the 'state update' happens after the append
        if 'amount' in transaction_data:
            self.current_state[f'shard_{self.shard_id}_balance'] += transaction_data['amount']
        
        print(f"Shard {self.shard_id}: Appended transaction. New balance: {self.current_state[f'shard_{self.shard_id}_balance']}")
        return True

    def get_latest_hash(self):
        return self.ledger[-1].calculate_hash()

    def get_current_state(self):
        return self.current_state

class DistributedLedger:
    def __init__(self, num_shards):
        self.shards = [Shard(i) for i in range(num_shards)]

    def process_transaction(self, transaction_data):
        # Simple sharding logic: hash transaction data to determine shard
        shard_index = int(hashlib.sha256(json.dumps(transaction_data, sort_keys=True).encode()).hexdigest(), 16) % len(self.shards)
        shard = self.shards[shard_index]
        
        # In a real system, CAS would be applied here to ensure state consistency
        # before allowing the append. For this demo, we directly call append.
        print(f"Processing transaction in Shard {shard.shard_id}...")
        return shard.append_transaction(transaction_data)

    def get_all_states(self):
        all_states = {}
        for shard in self.shards:
            all_states[f'shard_{shard.shard_id}'] = shard.get_current_state()
        return all_states

if __name__ == "__main__":
    # Example Usage
    num_shards = 2
    ledger = DistributedLedger(num_shards)

    # Simulate some transactions
    transactions = [
        {'from': 'userA', 'to': 'userB', 'amount': 100},
        {'from': 'userC', 'to': 'userD', 'amount': 50},
        {'from': 'userA', 'to': 'userC', 'amount': 20},
        {'from': 'userD', 'to': 'userB', 'amount': 75}
    ]

    for tx in transactions:
        ledger.process_transaction(tx)
        time.sleep(0.1) # Simulate time passing

    print("\n--- Final States ---")
    print(json.dumps(ledger.get_all_states(), indent=2))

    # Verify ledger integrity (simplified check)
    print("\n--- Ledger Integrity Check ---")
    for i, shard in enumerate(ledger.shards):
        print(f"Checking Shard {i}...")
        for j in range(1, len(shard.ledger)):
            entry = shard.ledger[j]
            expected_previous_hash = shard.ledger[j-1].calculate_hash()
            if entry.previous_hash != expected_previous_hash:
                print(f"  [ERROR] Shard {i}, Entry {j}: Hash mismatch! Expected {expected_previous_hash}, got {entry.previous_hash}")
            else:
                print(f"  [OK] Shard {i}, Entry {j}: Hash matches previous.")
