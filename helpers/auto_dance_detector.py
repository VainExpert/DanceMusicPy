import argparse
import json
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from collections import Counter, defaultdict
from typing import Dict, List, Optional, Tuple, Any

import numpy as np


@dataclass
class RhythmEstimate:
    method: str
    raw_bpm: float
    meter_hint: Optional[str] = None
    beats: Optional[List[float]] = None
    downbeats: Optional[List[float]] = None


def parse_range(value: str) -> Tuple[float, float]:
    lo, hi = value.split("-")
    return float(lo), float(hi)


def beats_per_measure(meter: str) -> int:
    return int(meter.split("/")[0])


def distance_to_range(value: float, lo: float, hi: float) -> float:
    if lo <= value <= hi:
        return 0.0
    if value < lo:
        return (lo - value) / lo
    return (value - hi) / hi


def bpm_candidates(raw_bpm: float) -> List[float]:
    candidates = {
        raw_bpm,
        raw_bpm * 2,
        raw_bpm / 2,
        raw_bpm * 4,
        raw_bpm / 4,
    }

    return sorted([c for c in candidates if 40 <= c <= 240])


def bpm_from_beats(beats: List[float]) -> float:
    beats_arr = np.asarray(beats, dtype=float)

    if len(beats_arr) < 2:
        raise ValueError("Not enough beats detected to estimate BPM.")

    intervals = np.diff(beats_arr)
    intervals = intervals[(intervals > 0.1) & (intervals < 3.0)]

    if len(intervals) == 0:
        raise ValueError("Invalid beat intervals.")

    return float(60.0 / np.median(intervals))


def infer_meter_from_beats_downbeats(
    beats: Optional[List[float]],
    downbeats: Optional[List[float]],
) -> Optional[str]:
    if not beats or not downbeats or len(downbeats) < 2:
        return None

    beats_arr = np.asarray(beats, dtype=float)
    downbeats_arr = np.asarray(downbeats, dtype=float)

    counts = []

    for start, end in zip(downbeats_arr[:-1], downbeats_arr[1:]):
        count = np.sum((beats_arr >= start - 0.05) & (beats_arr < end - 0.05))

        if count in {2, 3, 4}:
            counts.append(int(count))

    if not counts:
        return None

    meter_beats = int(round(np.median(counts)))

    if meter_beats in {2, 3, 4}:
        return "{}{}".format(meter_beats, "/4")

    return None


def find_best_dance(
    estimate: RhythmEstimate,
    dances: List[Dict[str, Any]],
) -> Dict[str, Any]:
    best = None

    for dance in dances:
        bpm_lo, bpm_hi = parse_range(dance["bpm"])
        mpm_lo, mpm_hi = parse_range(dance["mpm"])

        meter = dance["meter"]
        beats = beats_per_measure(meter)

        for bpm in bpm_candidates(estimate.raw_bpm):
            mpm = bpm / beats

            score = 0.0
            score += distance_to_range(bpm, bpm_lo, bpm_hi)
            score += distance_to_range(mpm, mpm_lo, mpm_hi)

            if estimate.meter_hint:
                if estimate.meter_hint == meter:
                    score -= 0.2
                else:
                    score += 0.25

            if best is None or score < best["score"]:
                best = {
                    "dance_de": dance["nameDe"],
                    "dance_eng": dance["nameEng"],
                    "type_de": dance["typeDe"],
                    "type_eng": dance["typeEng"],
                    "meter": meter,
                    "bpm": round(bpm, 2),
                    "mpm": round(mpm, 2),
                    "raw_bpm": round(estimate.raw_bpm, 2),
                    "score": round(score, 4),
                }

    if best is None:
        raise ValueError("No fitting dance found.")

    return best


def ensure_wav(audio_path: str, target_sr: int = 22050) -> Tuple[str, bool]:
    suffix = Path(audio_path).suffix.lower()

    if suffix == ".wav":
        return audio_path, False

    import librosa
    import soundfile as sf

    y, sr = librosa.load(audio_path, sr=target_sr, mono=True)

    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=".wav")
    tmp_path = tmp.name
    tmp.close()

    sf.write(tmp_path, y, sr)

    return tmp_path, True


def detect_librosa(audio_path: str) -> RhythmEstimate:
    import librosa

    y, sr = librosa.load(audio_path, sr=22050, mono=True)

    _, y_percussive = librosa.effects.hpss(y)

    tempo, beat_frames = librosa.beat.beat_track(y=y_percussive, sr=sr)
    beats = librosa.frames_to_time(beat_frames, sr=sr).tolist()

    return RhythmEstimate(
        method="librosa",
        raw_bpm=float(np.asarray(tempo).ravel()[0]),
        meter_hint=None,
        beats=[float(b) for b in beats],
        downbeats=None,
    )


def detect_essentia(audio_path: str) -> RhythmEstimate:
    from essentia.standard import MonoLoader, RhythmExtractor2013

    audio = MonoLoader(filename=audio_path, sampleRate=44100)()

    rhythm_extractor = RhythmExtractor2013(method="multifeature")
    bpm, beats, beats_confidence, _, _ = rhythm_extractor(audio)

    return RhythmEstimate(
        method="essentia",
        raw_bpm=float(bpm),
        meter_hint=None,
        beats=[float(b) for b in beats],
        downbeats=None,
    )


def detect_madmom(audio_path: str) -> RhythmEstimate:
    # Compatibility patch for older madmom versions.
    if not hasattr(np, "float"):
        setattr(np, "float", np.float64)
    if not hasattr(np, "int"):
        setattr(np, "int", np.int_)

    from madmom.features.downbeats import (
        RNNDownBeatProcessor,
        DBNDownBeatTrackingProcessor,
    )

    wav_path, is_temp = ensure_wav(audio_path)

    try:
        activations = RNNDownBeatProcessor()(wav_path)
        processor = DBNDownBeatTrackingProcessor(
            beats_per_bar=[2, 3, 4],
            fps=100,
        )

        output = processor(activations)

        beat_times = output[:, 0].astype(float).tolist()
        beat_numbers = output[:, 1].astype(int)

        downbeats = output[beat_numbers == 1, 0].astype(float).tolist()

        raw_bpm = bpm_from_beats(beat_times)

        meter_beats = int(np.max(beat_numbers))
        meter_hint = "{}/4".format(meter_beats) if meter_beats in {2, 3, 4} else None

        return RhythmEstimate(
            method="madmom",
            raw_bpm=raw_bpm,
            meter_hint=meter_hint,
            beats=[float(b) for b in beat_times],
            downbeats=[float(d) for d in downbeats],
        )

    finally:
        if is_temp:
            os.remove(wav_path)


def detect_beatnet(audio_path: str) -> RhythmEstimate:
    from BeatNet.BeatNet import BeatNet

    wav_path, is_temp = ensure_wav(audio_path, target_sr=22050)

    try:
        estimator = BeatNet(
            1,
            mode="offline",
            inference_model="DBN",
            plot=[],
            thread=False,
        )

        output = estimator.process(wav_path)
        output = np.asarray(output, dtype=float)

        if output.ndim != 2 or output.shape[1] < 2:
            raise ValueError("Unexpected BeatNet output format.")

        times = output[:, 0]
        labels = output[:, 1]

        beats = times.astype(float).tolist()

        rounded_labels = np.round(labels).astype(int)
        downbeats = times[rounded_labels == 1].astype(float).tolist()

        raw_bpm = bpm_from_beats(beats)

        max_label = int(np.max(rounded_labels))

        if max_label in {2, 3, 4}:
            meter_hint = "{}/4".format(max_label)
        else:
            meter_hint = infer_meter_from_beats_downbeats(beats, downbeats)

        return RhythmEstimate(
            method="beatnet",
            raw_bpm=raw_bpm,
            meter_hint=meter_hint,
            beats=[float(b) for b in beats],
            downbeats=[float(d) for d in downbeats],
        )

    finally:
        if is_temp:
            os.remove(wav_path)


def detect_beat_this(audio_path: str, device: str = "cpu") -> RhythmEstimate:
    from beat_this.inference import File2Beats

    file2beats = File2Beats(
        checkpoint_path="final0",
        device=device,
        dbn=False,
    )

    beats, downbeats = file2beats(audio_path)

    beats_list = np.asarray(beats, dtype=float).ravel().tolist()
    downbeats_list = np.asarray(downbeats, dtype=float).ravel().tolist()

    raw_bpm = bpm_from_beats(beats_list)
    meter_hint = infer_meter_from_beats_downbeats(beats_list, downbeats_list)

    return RhythmEstimate(
        method="beat_this",
        raw_bpm=raw_bpm,
        meter_hint=meter_hint,
        beats=[float(b) for b in beats_list],
        downbeats=[float(d) for d in downbeats_list],
    )


def get_wavebeat_checkpoint_dir() -> str:
    ckpt_dir = os.environ.get("WAVEBEAT_CKPT_DIR")

    if ckpt_dir:
        return os.path.abspath(ckpt_dir)

    candidates = [
        os.path.abspath("checkpoints"),
        os.path.abspath("wavebeat/checkpoints"),
        os.path.expanduser("~/wavebeat-checkpoints"),
    ]

    for candidate in candidates:
        if os.path.isdir(candidate):
            ckpts = [
                name for name in os.listdir(candidate)
                if name.endswith(".ckpt")
            ]

            if ckpts:
                return candidate

    raise RuntimeError(
        "No WaveBeat checkpoint found. Set WAVEBEAT_CKPT_DIR to a folder "
        "containing a .ckpt file."
    )


def detect_wavebeat(audio_path: str) -> RhythmEstimate:
    """
    Experimental. Requires WaveBeat repo setup and pretrained checkpoint.
    """

    from wavebeat.tracker import beatTracker

    wav_path, is_temp = ensure_wav(audio_path, target_sr=22050)

    try:
        ckpt_dir = get_wavebeat_checkpoint_dir()

        beats, downbeats = beatTracker(
            wav_path,
            ckpt_dir=ckpt_dir,
            use_gpu=False,
        )

        beats_list = np.asarray(beats, dtype=float).ravel().tolist()
        downbeats_list = np.asarray(downbeats, dtype=float).ravel().tolist()

        raw_bpm = bpm_from_beats(beats_list)
        meter_hint = infer_meter_from_beats_downbeats(
            beats_list,
            downbeats_list,
        )

        return RhythmEstimate(
            method="wavebeat",
            raw_bpm=raw_bpm,
            meter_hint=meter_hint,
            beats=[float(b) for b in beats_list],
            downbeats=[float(d) for d in downbeats_list],
        )

    finally:
        if is_temp:
            os.remove(wav_path)

def summarize_all_results(results: List[Dict[str, Any]]) -> Dict[str, Any]:
    successful = [
        r for r in results
        if "error" not in r
    ]

    failed = [
        r for r in results
        if "error" in r
    ]

    if not successful:
        return {
            "successful_methods": 0,
            "failed_methods": len(failed),
            "errors": failed,
        }

    bpms = np.asarray(
        [float(r["detected_bpm"]) for r in successful],
        dtype=float,
    )

    mpms = np.asarray(
        [float(r["detected_mpm"]) for r in successful],
        dtype=float,
    )

    meters = Counter(
        r["detected_meter"] for r in successful
        if r.get("detected_meter")
    )

    audio_meter_hints = Counter(
        r["meter_hint_from_audio"] for r in successful
        if r.get("meter_hint_from_audio")
    )

    dance_groups = defaultdict(list)

    for r in successful:
        dance_name = r["fitting_dance_eng"]
        dance_groups[dance_name].append(r)

    top_dances = []

    for dance_name, group in dance_groups.items():
        avg_score = float(
            np.mean([float(r["match_score"]) for r in group])
        )

        avg_bpm = float(
            np.mean([float(r["detected_bpm"]) for r in group])
        )

        avg_mpm = float(
            np.mean([float(r["detected_mpm"]) for r in group])
        )

        methods = [
            r["method"] for r in group
        ]

        top_dances.append(
            {
                "dance": dance_name,
                "votes": len(group),
                "methods": methods,
                "average_match_score": round(avg_score, 4),
                "average_bpm": round(avg_bpm, 2),
                "average_mpm": round(avg_mpm, 2),
            }
        )

    top_dances.sort(
        key=lambda item: (
            -item["votes"],
            item["average_match_score"],
        )
    )

    return {
        "successful_methods": len(successful),
        "failed_methods": len(failed),
        "average_bpm": round(float(np.mean(bpms)), 2),
        "median_bpm": round(float(np.median(bpms)), 2),
        "average_mpm": round(float(np.mean(mpms)), 2),
        "median_mpm": round(float(np.median(mpms)), 2),
        "meter_consensus": meters.most_common(1)[0][0] if meters else None,
        "meter_votes": dict(meters),
        "audio_meter_hint_consensus": (
            audio_meter_hints.most_common(1)[0][0]
            if audio_meter_hints
            else None
        ),
        "audio_meter_hint_votes": dict(audio_meter_hints),
        "best_dance_matches": top_dances,
        "errors": failed,
    }

METHODS = {
    "librosa": detect_librosa,
    "essentia": detect_essentia,
    "madmom": detect_madmom,
    "beatnet": detect_beatnet,
    "beat_this": detect_beat_this,
    "wavebeat": detect_wavebeat,
}


def analyze(audio_path: str, dance_db_path: str, method: str) -> Dict[str, Any]:
    with open(dance_db_path, "r", encoding="utf-8") as f:
        dances = json.load(f)["danceDB"]

    estimate = METHODS[method](audio_path)
    dance = find_best_dance(estimate, dances)

    return {
        "method": estimate.method,
        "detected_meter": dance["meter"],
        "meter_hint_from_audio": estimate.meter_hint,
        "detected_bpm": dance["bpm"],
        "detected_mpm": dance["mpm"],
        "raw_detected_bpm": dance["raw_bpm"],
        "fitting_dance_de": dance["dance_de"],
        "fitting_dance_eng": dance["dance_eng"],
        "dance_type": dance["type_eng"],
        "match_score": dance["score"],
        "beats_detected": len(estimate.beats or []),
        "downbeats_detected": len(estimate.downbeats or []),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("audio_file")
    parser.add_argument("--db", default="danceDB.json")
    parser.add_argument(
        "--method",
        choices=list(METHODS.keys()) + ["all"],
        default="all",
    )

    args = parser.parse_args()

    if args.method == "all":
        results = []

        for method_name in METHODS:
            try:
                results.append(analyze(args.audio_file, args.db, method_name))
            except Exception as e:
                results.append(
                    {
                        "method": method_name,
                        "error": str(e),
                    }
                )

        output = {
            "summary": summarize_all_results(results),
            "methods": results,
        }

        print(json.dumps(output, indent=2, ensure_ascii=False))

    else:
        result = analyze(args.audio_file, args.db, args.method)
        print(json.dumps(result, indent=2, ensure_ascii=False))