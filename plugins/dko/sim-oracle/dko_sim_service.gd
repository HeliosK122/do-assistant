extends SceneTree

# Deterministic Dungekon Online Sim.step() RPC daemon over 127.0.0.1 TCP (JSON-Lines).
# Security & Fidelity invariants:
# - Binds strictly to 127.0.0.1:<port> (ephemeral port chosen by steam-core).
# - Requires mandatory DKO_SIM_TOKEN environment variable (never passed on CLI).
# - Keeps warm in-memory `Sim` instances keyed by `session_key` AND serializes `state_json`
#   with `JSON.stringify(saved, "", false)` (`sort_keys=false`) so Godot Dictionary insertion
#   order (notably `hero.equip` folded by `econ_digest()`) is preserved 100% bit-exact both
#   across segments and across cold oracle restarts.
# - Pure in-memory Sim computation: zero disk writes, zero external network access.

const MAX_SESSIONS: int = 512

var _server := TCPServer.new()
var _token: String = ""
var _peers: Array = [] # Array of { "peer": StreamPeerTCP, "buf": PackedByteArray }
var _sessions: Dictionary = {} # session_key -> Sim
var _session_order: Array = []
var _quit_now: bool = false

func _initialize() -> void:
	var port: int = 0
	var args := OS.get_cmdline_user_args()
	for i in args.size():
		if args[i] == "--port" and i + 1 < args.size():
			port = int(args[i + 1])
	_token = OS.get_environment("DKO_SIM_TOKEN")
	if _token == "":
		printerr("MISSING_DKO_SIM_TOKEN")
		_quit_now = true
		return
	if port <= 0 or port > 65535:
		printerr("INVALID_PORT=", port)
		_quit_now = true
		return
	var err := _server.listen(port, "127.0.0.1")
	if err != OK:
		printerr("LISTEN_ERROR=", err)
		_quit_now = true
		return

func _ct_eq(a: String, b: String) -> bool:
	var ba := a.to_utf8_buffer()
	var bb := b.to_utf8_buffer()
	if ba.size() != bb.size() or ba.is_empty():
		return false
	var diff: int = 0
	for i in ba.size():
		diff |= ba[i] ^ bb[i]
	return diff == 0

func _remember_session(key: String, sim: Sim) -> void:
	if key == "":
		return
	if _sessions.has(key):
		_sessions[key] = sim
		return
	while _session_order.size() >= MAX_SESSIONS:
		var oldest: String = str(_session_order.pop_front())
		_sessions.erase(oldest)
	_sessions[key] = sim
	_session_order.append(key)

func _process(_delta: float) -> bool:
	if _quit_now:
		return true
	while _server.is_connection_available():
		var peer := _server.take_connection()
		if peer != null:
			peer.set_no_delay(true)
			_peers.append({"peer": peer, "buf": PackedByteArray()})

	var i := _peers.size() - 1
	while i >= 0:
		var entry: Dictionary = _peers[i]
		var peer: StreamPeerTCP = entry["peer"]
		peer.poll()
		var st := peer.get_status()
		if st == StreamPeerTCP.STATUS_ERROR or st == StreamPeerTCP.STATUS_NONE:
			_peers.remove_at(i)
			i -= 1
			continue
		var avail := peer.get_available_bytes()
		if avail > 0:
			var got := peer.get_data(avail)
			if got[0] == OK:
				var buf: PackedByteArray = entry["buf"]
				buf.append_array(got[1])
				while true:
					var nl := buf.find(10) # '\n'
					if nl < 0:
						break
					var line_bytes := buf.slice(0, nl)
					buf = buf.slice(nl + 1)
					var line := line_bytes.get_string_from_utf8().strip_edges()
					if line != "":
						var resp := _handle_line(line)
						var out := (JSON.stringify(resp, "", false) + "\n").to_utf8_buffer()
						peer.put_data(out)
				entry["buf"] = buf
		i -= 1
	OS.delay_msec(1)
	return _quit_now

func _handle_line(line: String) -> Dictionary:
	var parsed: Variant = JSON.parse_string(line)
	if typeof(parsed) != TYPE_DICTIONARY:
		return {"ok": false, "error": "invalid_json"}
	var req: Dictionary = parsed
	if not _ct_eq(str(req.get("token", "")), _token):
		return {"ok": false, "error": "unauthorized"}

	var op := str(req.get("op", ""))
	if op == "ping":
		return {"ok": true, "build": Defs.BUILD}
	if op == "shutdown":
		_quit_now = true
		return {"ok": true}
	if op == "new_state":
		var st: Dictionary = Sim.new_state(int(req.get("seed", 1)), str(req.get("cls", "knight")), str(req.get("name", "Oracle")))
		var acct: Dictionary = Account.empty()
		Account.inject_new(acct, st)
		return {"ok": true, "state": st, "state_json": JSON.stringify(st, "", false)}
	if op != "step_segment":
		return {"ok": false, "error": "unknown_op"}

	var session_key := str(req.get("session_key", ""))
	var sim: Sim = null
	if session_key != "" and _sessions.has(session_key):
		sim = _sessions[session_key]
	else:
		var raw_state_var: Variant = null
		var state_json_str := str(req.get("state_json", ""))
		if state_json_str != "":
			raw_state_var = JSON.parse_string(state_json_str)
		if typeof(raw_state_var) != TYPE_DICTIONARY:
			raw_state_var = req.get("state")
		if typeof(raw_state_var) != TYPE_DICTIONARY:
			return {"ok": false, "error": "missing_state"}
		var raw_state: Dictionary = Sim._ints(raw_state_var)
		sim = Sim.new(raw_state)
		sim.rare_mode = "client"
		sim.rec_claims = true
		_remember_session(session_key, sim)

	sim.claims = []
	sim.now = int(req.get("now", 0))

	var seeds_map := {}
	if typeof(req.get("seeds")) == TYPE_DICTIONARY:
		for k: Variant in req["seeds"]:
			seeds_map[int(str(k))] = int(req["seeds"][k])
	sim.seed_fn = func(idx: int) -> int:
		return int(seeds_map.get(idx, 0))

	# Mirror NetClient._begin(): canonicalize transient BEFORE packets/intents/steps.
	sim.canon_transient()
	var seg_t: Dictionary = sim.transient()

	# Apply server grant packets at segment start (identical to NetClient._begin()).
	var seg_pk: Array = []
	if typeof(req.get("packets")) == TYPE_ARRAY:
		for p: Variant in req["packets"]:
			if typeof(p) == TYPE_DICTIONARY and typeof(p.get("gids")) == TYPE_ARRAY:
				sim.apply_intent({"a": "packet", "gids": p["gids"]})
				if p.has("id"):
					seg_pk.append(int(p["id"]))

	var seg_in: Array = []
	if typeof(req.get("intents")) == TYPE_ARRAY:
		for raw_it: Variant in req["intents"]:
			if typeof(raw_it) != TYPE_DICTIONARY:
				continue
			var clean: Dictionary = Sim._ints(JSON.parse_string(JSON.stringify(raw_it)))
			if not Sim.intent_ok(clean):
				continue
			var cur_tick := int(sim.st["tick"])
			var ierr := sim.apply_intent(clean)
			if ierr == "":
				seg_in.append([cur_tick, clean])

	var max_ticks := clampi(int(req.get("max_ticks", NetClient.SEG_TICKS)), 1, NetClient.SEG_TICKS)
	var start_tick := int(sim.st["tick"])
	var boss_down := false
	var stalled_missing_seed := false

	for _step_idx in max_ticks:
		var t_now := int(sim.st["tick"])
		if t_now % Sim.RESEED_TICKS == 0 and not seeds_map.has(t_now / Sim.RESEED_TICKS):
			stalled_missing_seed = true
			break
		var evs: Array = sim.step()
		if not sim.claims.is_empty():
			seg_in.append_array(sim.claims)
			sim.claims = []
		for ev: Variant in evs:
			if typeof(ev) == TYPE_DICTIONARY and str(ev.get("e", "")) == "die" and (bool(ev.get("boss", false)) or bool(ev.get("mini", false))):
				boss_down = true
		if boss_down or int(sim.st["tick"]) - start_tick >= max_ticks or seg_in.size() >= NetClient.MAX_SEG_INTENTS:
			break

	var end_tick := int(sim.st["tick"])
	var seq := int(req.get("seq", 0))
	var saved_state: Dictionary = sim.save_state()
	var out := {
		"ok": true,
		"from": start_tick,
		"to": end_tick,
		"pk": seg_pk,
		"in": seg_in,
		"t": seg_t,
		"h": sim.econ_digest(),
		"hp": sim.econ_parts(),
		"boss_down": boss_down,
		"stalled_missing_seed": stalled_missing_seed,
		"state": saved_state,
		"state_json": JSON.stringify(saved_state, "", false),
	}
	if seq % NetClient.FULL_HASH_EVERY == 0:
		out["hf"] = sim.econ_hash()
	return out
