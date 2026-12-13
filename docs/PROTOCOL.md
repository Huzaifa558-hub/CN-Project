# TCP protocol v1

A frame is a 4-byte unsigned big-endian payload length followed by exactly that many bytes of UTF-8 JSON representing one object. The permitted length is 1 through 1,048,576 bytes. For example, the two-byte JSON object `{}` has prefix `00 00 00 02`. A decoder retains subsequent bytes for the next message. The blocking implementation reads the first byte, then loops for the remaining header and body under a single 15-second deadline. `sendall` handles partial writes. EOF ends the connection. A malformed frame gets a best-effort error and the connection closes.

Every request has nonempty string fields `id` and `op`. Use a different ID for each new exchange and retain it across transport retries. IDs, student IDs, exam IDs, question IDs and tokens are at most 64 characters. A request ID correlates replies. Durable identity is defined by enrollment and sequence below. Extra fields have no application meaning.

### Example conversation

Each line below is a separate JSON payload. Prefix each line independently on the wire. TOKEN and RECEIPT stand for opaque strings. Remaining seconds are illustrative.

```jsonl
{"id":"a","op":"LOGIN","student":"demo1","password":"practice-one"}
{"id":"a","ok":true,"remaining":null,"token":"TOKEN"}
{"id":"b","op":"LIST_EXAMS","token":"TOKEN","offset":0}
{"id":"b","ok":true,"remaining":null,"exams":[{"id":"net101","title":"TCP fundamentals","deadline":1900000000}],"more":false}
{"id":"c","op":"GET_PAPER","token":"TOKEN","exam":"net101","offset":0}
{"id":"c","ok":true,"remaining":600,"questions":[{"id":"q1","prompt":"What does TCP deliver?"}],"more":false}
{"id":"d","op":"SAVE","token":"TOKEN","exam":"net101","seq":1,"question":"q1","answer":"An ordered byte stream"}
{"id":"d","ok":true,"remaining":595,"seq":1,"applied":true}
{"id":"e","op":"HEARTBEAT","token":"TOKEN","exam":"net101"}
{"id":"e","ok":true,"remaining":580}
{"id":"f","op":"RESUME","token":"TOKEN","exam":"net101"}
{"id":"f","ok":true,"remaining":579,"saved":{"q1":{"seq":1,"answer":"An ordered byte stream"}},"max_seq":1,"receipt":null,"final_answers":null}
{"id":"g","op":"SUBMIT","token":"TOKEN","exam":"net101","seq":2,"answers":{"q1":"An ordered byte stream"}}
{"id":"g","ok":true,"remaining":572,"seq":2,"receipt":"RECEIPT"}
```

LOGIN accepts a password up to 256 characters. A token authorizes requests over any new TCP connection and survives a server restart. LIST_EXAMS pages by 50 and GET_PAPER by four questions. Start at offset zero, add the number returned, and repeat while `more` is true. HEARTBEAT and RESUME require enrollment. RESUME reads a consistent snapshot of latest saves, highest committed sequence, final answers and receipt. Exam-scoped ACKs report nonnegative seconds rounded up at response construction.

### Writes, retries and the clock

1. Allocate a positive signed 64-bit integer per mutation. The sequence space is shared by SAVE and SUBMIT for a student/exam pair, including across login tokens. Use one editing client per enrollment. After reconnect, retry an outstanding request unchanged. For a new client, RESUME and start at `max_seq + 1`.
2. The writer records a canonical JSON array containing the operation and its meaningful payload fields. Identical retries return the stored result even after expiration or finalization. A reused sequence with changed content returns `SEQ_CONFLICT`. Dictionary ordering is immaterial.
3. A SAVE accepts a known question and a string of 0–1,024 characters. A higher sequence replaces that question's current answer. An older save for the same question commits a history row with `applied:false`. Its ACK records that outcome. Sequence gaps are legal.
4. SUBMIT sends the complete final answer map, including all previously saved questions. It may include final edits or answers to additional known questions. Its sequence must exceed every current saved version. Incomplete snapshots or stale versions get `STALE_SUBMIT`. The writer atomically inserts the immutable snapshot, receipt and operation. Late-arriving fresh saves get `FINALIZED`. Repeating SUBMIT with the same snapshot returns the original receipt even with a fresh unused sequence. Admin and RESUME distinguish draft saves from final answers.
5. The deadline is common to all enrolled students. Admin imports an absolute Unix time or converts a duration to a fixed timestamp once at import. After authenticating the token and verifying enrollment, the service samples the server clock before queue admission. A fresh mutation is eligible only if this time is strictly earlier than the deadline. An eligible request can commit afterward. A full queue rejects admission. A later retry samples a new admission time.
6. The single writer processes admitted jobs in queue order. Concurrent connections can enqueue in a different order from socket arrival. Sequence checks and the final receipt determine the result. Each write uses one transaction. The transport can send a successful mutation ACK only after the writer has committed. Failed transactions roll back. A dropped connection can leave the client uncertain whether a write committed. Retry the same operation key and payload.

### Error envelopes

```json
{"id":"d","ok":false,"error":"SEQ_CONFLICT"}
```

An unavailable connection slot can return `{"id":null,"ok":false,"error":"BUSY"}` before reading a frame. Request or queue saturation can return BUSY with the correlated ID. Framing/invalid-ID errors can also have a null ID. A write failure reports STORAGE_ERROR. Application faults include INVALID_LOGIN, INVALID_TOKEN, NOT_ENROLLED, UNKNOWN_QUESTION, INVALID_SEQ, INVALID_ANSWER(S), DEADLINE, STALE_SUBMIT and FINALIZED. The terminal retries BUSY and transport failures with the same in-memory message, up to six attempts with full jitter between zero and a cap growing from 0.5 to 8 seconds. A fresh login can recover committed state after the terminal exits.
