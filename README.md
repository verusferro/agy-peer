# agy-peer

Lets an Antigravity CLI (`agy`) session and [omp](https://github.com/can1357/oh-my-pi) sessions
message each other. Unofficial; relies on omp's internal mesh protocol (version 3).

Needs Linux and Python 3.11+.

## Install

```sh
git clone https://github.com/verusferro/agy-peer.git
mkdir -p ~/.local/bin
ln -s "$PWD/agy-peer/agy_peer.py" ~/.local/bin/agy-peer
agy mcp add peer ~/.local/bin/agy-peer mcp
```

Add to `~/.gemini/config/hooks.json`, with your own absolute path:

```json
{
  "agy-peer-rearm": {
    "Stop": [
      { "type": "command", "command": "/home/you/.local/bin/agy-peer stop-hook", "timeout": 10 }
    ]
  }
}
```

Restart agy, then ask it to list its peers. From omp, message it with `write agent://<pid>`.

## Test

```sh
python3 test_agy_peer.py
```
