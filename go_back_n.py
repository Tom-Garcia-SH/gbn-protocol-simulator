import time, queue, threading, logging

class GBN_sender:
    def __init__(self, input_file, window_size, packet_len, nth_packet, send_queue, ack_queue, timeout_interval, logger):
        # Initialize instance variables
        self.input_file = input_file
        self.window_size = window_size
        self.packet_len = packet_len
        self.nth_packet = nth_packet
        self.send_queue = send_queue
        self.ack_queue = ack_queue
        self.timeout_interval = timeout_interval
        self.logger = logger
        
        # Initialize the base to 0, indicating the sequence number of the first unacknowledged packet
        self.base = 0
        
        # Prepare packets from the input file
        self.packets = self.prepare_packets()
        
        # Initialize acks_list with False values to track unacknowledged packets
        self.acks_list = [False] * len(self.packets)
        
        # Initialize packet_timers to track timeouts for each packet
        self.packet_timers = [0] * len(self.packets)
        
        # Initialize dropped_list to keep track of packets that have been dropped
        self.dropped_list = []

        # Used to track the number of packets sent (for drop logic)
        self.sent_counter = 0

        # Initialize locks for thread-safety
        self.base_lock = threading.Lock()         # Protects self.base
        self.packet_timers_lock = threading.Lock() # Protects self.packet_timers
        self.dropped_list_lock = threading.Lock()  # Protects self.dropped_list
        self.sent_counter_lock = threading.Lock() # Protects self.sent_counter
        
    def prepare_packets(self):
        """
        Reads data from the input_file and converts it into binary packets.
        Each packet has the format: [data bits][16-bit sequence number].
        """
        packets = []
        
        try:
            # Read the input file and convert it into a binary string representation
            with open(self.input_file, 'r') as file:
                data = file.read()

            # Convert the data to binary representation with each character as 8-bit ASCII
            binary_data = ''.join(format(ord(char), '08b') for char in data)

            # Calculate the number of data bits per packet (packet length minus 16 bits for the sequence number)
            data_bits_per_packet = self.packet_len - 16

            # Split the binary data into chunks of data_bits_per_packet
            for seq_num in range(0, len(binary_data), data_bits_per_packet):
                # Extract a chunk of data bits
                data_chunk = binary_data[seq_num:seq_num + data_bits_per_packet]

                # Convert the sequence number to a 16-bit binary string
                sequence_number = format(seq_num // data_bits_per_packet, '016b')

                # Create the packet by concatenating data bits with the sequence number
                packet = data_chunk + sequence_number

                # Append the packet to the list
                packets.append(packet)

            return packets
        
        except Exception:
            raise

    def send_packets(self):  
        # Iterate through packets within the current window
        for seq_num in range(self.base, min(self.base + self.window_size, len(self.packets))):
            # Log the sending action
            self.logger.info(f"sending packet {seq_num}")

            # Locking packet_timers while modifying it
            with self.packet_timers_lock:  
                # Start the timer for the packet (store the current time)
                self.packet_timers[seq_num] = time.time()
            
            with self.sent_counter_lock:
                # Increment the sent_counter before sending each packet to track the total number of packets sent (for drop logic).
                self.sent_counter += 1

            # Check if the packet should be dropped (simulated packet loss)
            if self.nth_packet > 0 and self.sent_counter % self.nth_packet == 0:
                # Locking dropped_list while modifying it
                with self.dropped_list_lock:  # Locking dropped_list
                    # Log the drop event and add the sequence number to the dropped list
                    self.dropped_list.append(seq_num)
                self.logger.info(f"packet {seq_num} dropped")    
                continue  # Skip sending this packet
            
            # Enqueue the packet for sending
            self.send_queue.put(self.packets[seq_num])
    
    def send_next_packet(self):
        # Lock self.base to safely modify it
        with self.base_lock:  # Locking self.base
            # Increment the base to move the sliding window forward
            self.base += 1

        # Ensure we don't try to send packets beyond the total number of packets
        if self.base >= len(self.packets) - self.window_size + 1:
            return  # No more packets to send

        # Get the last packet in the sliding window
        seq_num = self.base + self.window_size - 1  # The sequence number of the last packet
        packet = self.packets[seq_num]  # Retrieve the packet from the packets list

        # Log the sending action
        self.logger.info(f"sending packet {seq_num}")

        # Locking packet_timers while modifying it
        with self.packet_timers_lock:  
            # Start a timer for the packet to track the timeout
            self.packet_timers[seq_num] = time.time()

        with self.sent_counter_lock:
            # Increment the sent_counter before sending each packet to track the total number of packets sent (for drop logic).
            self.sent_counter += 1

        # Check if the packet is the nth_packet and if it should be dropped
        if self.nth_packet > 0 and self.sent_counter % self.nth_packet == 0:
            # Locking dropped_list while modifying it
            with self.dropped_list_lock:  # Locking dropped_list
                # Simulate packet drop by appending the sequence number to the dropped_list
                self.dropped_list.append(seq_num)
            self.logger.info(f"packet {seq_num} dropped")
            return  # Packet is dropped, so we do not enqueue it

        # Enqueue the packet to the send_queue for transmission
        self.send_queue.put(packet)

    def check_timers(self):
        # Iterate through the packets in the current sliding window
        for seq_num in range(self.base, min(self.base + self.window_size, len(self.packets))):
            # Check if the packet has timed out
            if self.packet_timers[seq_num] != 0:
                elapsed_time = time.time() - self.packet_timers[seq_num]
                if elapsed_time > self.timeout_interval:
                    # Log the timeout event
                    self.logger.info(f"packet {seq_num} timed out")
                    return True  # Timeout occurred, return True
        
        # No timeouts detected, return False
        return False

    def receive_acks(self):
        while True:
            try:
                # Dequeue acknowledgment from ack_queue
                ack = self.ack_queue.get(timeout=2)  # Use a timeout to prevent indefinite blocking
                # Check if the acknowledgment is valid and not redundant
                if 0 <= ack < len(self.acks_list):
                    if self.acks_list[ack]:
                        # Log that the acknowledgment is ignored because it was already received
                        self.logger.info(f"ack {ack} received, Ignoring")
                    else:
                        # Mark the packet as acknowledged
                        self.acks_list[ack] = True
                        # Log the received acknowledgment
                        self.logger.info(f"ack {ack} received")
                        # Call send_next_packet to send the next packet in the sliding window
                        self.send_next_packet()
                
            except queue.Empty:
                # If no acknowledgment is available, continue to listen
                pass
              
    def run(self):
        # Send the initial batch of packets in the sliding window
        self.send_packets()

        # Start the thread to receive acknowledgments
        ack_thread = threading.Thread(target=self.receive_acks)
        ack_thread.daemon = True  # Set the thread as daemon so it exits when the main program exits
        ack_thread.start()

        # Continuously check for timeouts and retransmit packets if necessary
        while self.base < len(self.packets):
            # Check for timeouts in the sliding window
            if self.check_timers():
                # If a timeout occurs, retransmit the packets in the sliding window
                self.send_packets()

            time.sleep(0.1)  # Sleep briefly to avoid excessive CPU usage in the loop

        # All packets have been sent and acknowledged, signal the receiver that transmission is complete
        self.send_queue.put(None)
    
class GBN_receiver:
    def __init__(self, output_file, send_queue, ack_queue, logger):
        # Assigning the parameters to instance variables
        self.output_file = output_file  # The file where received data will be written
        self.send_queue = send_queue    # Queue to receive packets from the sender
        self.ack_queue = ack_queue      # Queue to send acknowledgments to the sender
        self.logger = logger            # Logger to log events during reception

        # Initialize additional instance variables
        self.packet_list = []           # List to store received packets
        self.expected_seq_num = 0      # The sequence number of the next expected packet

    def process_packet(self, packet):
        """
        Process each packet received from the sender.
        If the packet's sequence number matches the expected sequence number, 
        it is added to the packet list and an acknowledgment is sent.
        If the packet is out of order, resend the last acknowledged sequence number.
        """
        # Extract the sequence number from the packet
        seq_num = int(packet[-16:], 2)  # Extract last 16 bits as the sequence number
        
        # Check if the packet is in order (i.e., matches the expected sequence number)
        if seq_num == self.expected_seq_num:
            # Extract the data part of the packet (the first part excluding the sequence number)
            data = packet[:-16]  # All but the last 16 bits represent the data

            # Append the packet's data to the list
            self.packet_list.append(data)

            # Log the successful reception of the packet
            self.logger.info(f"packet {seq_num} received")

            # Send acknowledgment for this packet
            self.ack_queue.put(seq_num)

            self.expected_seq_num += 1

            return True
        else:
            # Packet is out of order, resend acknowledgment for the last successfully received packet
            self.ack_queue.put(self.expected_seq_num - 1)

            # Log the out-of-order packet
            self.logger.info(f"packet {seq_num} received out of order")

            return False
    
    def write_to_file(self):
        # Join the binary data from the packet_list to form the full binary string
        full_binary_data = ''.join(self.packet_list)

        # Convert the binary data back to text (ASCII characters)
        text_data = ''
        for i in range(0, len(full_binary_data), 8):
            # Extract 8 bits at a time and convert to a character
            byte = full_binary_data[i:i+8]
            text_data += chr(int(byte, 2))  # Convert each byte to its corresponding character

        # Write the decoded text to the output file
        try:
            with open(self.output_file, 'w') as file:
                file.write(text_data)
        except Exception:
            raise

    def run(self):
        while True:
            try:
                # Wait for a packet from the send_queue
                packet = self.send_queue.get(timeout=1)  # Use a timeout to prevent indefinite blocking
                
                if packet is None:
                    break  # Exit the loop as the transmission has ended
                
                # Process the received packet
                self.process_packet(packet)
                    
            except queue.Empty:
                # If no packet is available (queue is empty), just keep waiting
                pass
        
        # Once all packets have been processed, write to the file
        self.write_to_file()
