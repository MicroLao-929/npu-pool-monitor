"""Parse A5 (single chip/NPU) and A3 (two chips/NPU) npu-smi output."""
import re


def _blank_card(model, health):
    return dict(model=model, health=health, hbm_mb=0, capacity_mb=0,
                idle_marker=False, processes=[])


def process_table(raw):
    """Parse A5 (8 NPUs, 1 chip each) and A3 (8 NPUs, 2 chips each) npu-smi output.

    A3 rows expose NPU and Chip in separate columns; chips belonging to the same
    NPU are aggregated into one pool card slot (HBM summed, processes merged).
    """
    cards, last, in_processes, chip_column = {}, None, False, False

    def absorb_a3_hbm(card, line):
        pairs = re.findall(r"(\d+)\s*/\s*(\d+)", line)
        if not pairs:
            return
        used, total = map(int, pairs[-1])
        if not total:
            return
        card["hbm_mb"] = (card.get("hbm_mb") or 0) + used
        card["capacity_mb"] = (card.get("capacity_mb") or 0) + total

    for line in raw.splitlines():
        cols = [s.strip() for s in line.strip().strip("|").split("|")]
        if "Process id" in line and "Process name" in line:
            chip_column = bool(cols) and "chip" in cols[0].lower()
            in_processes = True
            continue
        if not in_processes:
            if len(cols) >= 3 and cols[0].isdigit() and cols[1].startswith("Ascend"):
                last = int(cols[0])
                cards[last] = _blank_card(cols[1], cols[2])
                continue
            m = re.match(r"^(\d+)\s+(Ascend\S+)$", cols[0]) if cols else None
            if m and len(cols) >= 2:
                dev, model = int(m[1]), m[2]
                if dev not in cards:
                    cards[dev] = _blank_card(model, cols[1])
                elif cols[1] and cols[1].lower() != "ok" and cards[dev]["health"].lower() == "ok":
                    cards[dev]["health"] = cols[1]
                last = dev
                continue
            if last is not None and last in cards:
                if cols and re.match(r"^\d+\s+\d+$", cols[0]):
                    # A3 chip row: aggregate both chips into this NPU slot.
                    absorb_a3_hbm(cards[last], line)
                    continue
                pairs = re.findall(r"(\d+)\s*/\s*(\d+)", line)
                if pairs and line.rstrip().endswith("|"):
                    used, total = map(int, pairs[-1])
                    if total:
                        cards[last]["hbm_mb"] = used
                        cards[last]["capacity_mb"] = total
                        last = None
            continue
        idle = re.search(r"No running processes found in NPU\s+(\d+)\b", line, re.I)
        if idle and int(idle[1]) in cards:
            cards[int(idle[1])]["idle_marker"] = True
            continue
        if chip_column:
            m = re.match(r"^(\d+)\s+(\d+)$", cols[0]) if cols else None
            if m and len(cols) >= 4 and cols[1].isdigit():
                dev = int(m[1])
                if dev in cards:
                    memory = cols[3]
                    cards[dev]["processes"].append(dict(pid=int(cols[1]), name=cols[2],
                        memory_mb=int(memory) if memory.isdigit() else None))
            continue
        if len(cols) >= 4 and cols[0].isdigit() and cols[1].isdigit():
            dev = int(cols[0])
            if dev in cards:
                memory = cols[3]
                cards[dev]["processes"].append(dict(pid=int(cols[1]), name=cols[2],
                    memory_mb=int(memory) if memory.isdigit() else None))
    valid = (in_processes and set(cards) == set(range(8))
             and all(v["idle_marker"] or v["processes"] for v in cards.values()))
    return cards, bool(valid)
