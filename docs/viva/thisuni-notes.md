\# Client interaction in Raft (section 8)



\## Why must a client use the same request ID when it retries?

The leader can commit a command and then crash before it replies. The client does not

know if the command happened, so it sends it again. With the same request ID, the state

machine recognises it and does not create a second job.



\## What can go wrong if a client reads from a follower?

A follower can be behind the leader, so the client may read old data. For example, a job

shows QUEUED although it is already COMPLETED.



Even an old leader that is cut off from the majority can return old data. It must confirm

that it is still leader before a strong read. In Continuum, a strong read commits a

READ\_BARRIER entry first.

