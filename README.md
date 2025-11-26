# P2P file transfer with BitTorrent protocol

Mușat-Mare Cristian-Cosmin
332CD

This homework uses 3 structures:
- FileInfo: used for sending, from peers to tracker,
  the name of file along with its number of segments.
- HashInfo: used for sending, from peers to tracker,
  the hash of a file along with the name of the file it belongs to and its
  segment number within the file.
- Message: used for sending update messages (e.g. a peer downloaded a file
  completely or all files or a hash, tracker tells peers to stop uploading),
  request messeges (e.g. file information or hash request),
  reply messages (e.g. file information or hash reply).
  Message contains the file name, the number of segments to the file,
  the swarm of that file (a.k.a. the peers which completely own the file,
  a 2D array whereby for every hash the list of owners is known. (for file info requests).
  The swarm and segPeers arrays are binary, meaning if the value is 1 then
  the that respective peer owns the file or segment.
  Message also contains the segment number and the hash (for hash requests),
  and all the flags for the type of message. 

In order to send structures like this over MPI, corresponding datatypes were
created.
Static arrays were used inside the structures for simplicity.
Macros were also used for each type of message.

The tracker uses a Hash Map to store the information about files (the key
is the file name).

The hash function is not my intelectual propriety.
Reference: https://stackoverflow.com/questions/7666509/hash-function-for-string

Peer:

- Composed input file name and read peer data.
- Send number of owned files to tracker.
- Send file name and number of segments for each owned file using
  the FileInfo structure.
- Send all hashes, one by one, for each owned file using the HashInfo structure.
- Wait for tracker to finish initialization.
- Start downloading and uploading hashes.

Tracker:

- Receive the number of owned files from each peer.
- Receive the total of owned file names from each peer and based on
  the existence of the file entry in the hash map either add the entry
  or update the swarm for that file since the peer owns it completely.
- Receive the total of owned hashes from each peer.
- Send messages to all peers that initialization is complete.
- Receive messages until all peers have completed downloading.
  Decide what action to take based on the flag set. Also for each response
  set the corresponding flag.
  If flag is FILE_INFO_REQ send back to sender the number of segments,
  the swarm and the 2D segPeers array.
  If flag is DOWNLOADED_FILE just update the swarm for that specific file.
  If flag is DOWNLOADED_ALL then increase the number of finished peers.
  If flag is DOWNLOADED_HASH then update the 2D segPeers array.
- Lastly, after all peers finished downloading send messages to peers to stop
  uploading. Also set the STOP_UPLOAD flag.

Download thread:

- For each wanted file that hasn't been downloaded yet
  send file info requests to tracker with the FILE_INFO_REQ flag.
- Receive the information for each wanted file.
- Download hashes : select a file that hasn't been downloaded completely
  (if no such file then all files were downloaded so send message to tracker
  in this regard), select the first hash that a peer to download from is found
  (if no peer was found then the file has already been downloaded so let
  the tracker know and write the output file), send a hash request and wait
  for the response.
  If 10 hashes were downloaded send update messages to the tracker. 
- Redo the process starting with getting file info updated for not yet download wanted files.

Upload thread:

- Receive messages that can either be stop upload or hash requests.
- If received a hash request search through the owned files first then the
  wanted files (peer has the hash since it has been determined previously in
  the download thread), then send the hash back.

Download thread can only receive messages with the DOWNLOAD_TAG whereas
the upload thread can only receive messages with the UPLOAD_TAG.

Message structure was used for different types of messages for simplicity
and due to the random order they can be received in (the message type can't
be predicted). 
