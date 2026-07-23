import os
import asyncio
import logging
import numpy as np
from pathlib import Path
import aiohttp
import scipy.signal
from faster_whisper import WhisperModel

class Transcriber:
    def __init__(self, model_size="large-v3-turbo"):
        logging.info(f"Loading faster-whisper {model_size} model...")
        # device="cpu" is safer for general compatibility. 
        # On Ubuntu+CUDA, user can change this to "cuda" and compute_type="float16"
        self.model = WhisperModel(model_size, device="cpu", compute_type="int8")

    async def transcribe_stream(self, stream_response: aiohttp.ClientResponse, output_path: Path, rj_id: str, title: str, prog: any, file_task: any, main_task: any):
        """
        Pipes data from aiohttp response into ffmpeg for decoding to 48kHz/Stereo,
        forks the data into 1-second chunks for acoustic analysis,
        and accumulates 30-second chunks for Whisper transcription.
        """
        cmd = [
            'ffmpeg',
            '-y',
            '-i', 'pipe:0',
            '-f', 's16le',
            '-acodec', 'pcm_s16le',
            '-ar', '48000',
            '-ac', '2',
            'pipe:1'
        ]
        
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL
        )
        
        async def pipe_input():
            try:
                async for chunk in stream_response.content.iter_chunked(8192):
                    if process.returncode is not None:
                        break
                    process.stdin.write(chunk)
                    await process.stdin.drain()
                    if prog and file_task is not None and main_task is not None:
                        prog.update_task(main_task, advance=len(chunk))
                        prog.update_task(file_task, advance=len(chunk))
            except Exception as e:
                logging.error(f"Error writing to ffmpeg: {e}")
            finally:
                if process.stdin:
                    process.stdin.close()
                    try:
                        await process.stdin.wait_closed()
                    except:
                        pass
        
        input_task = asyncio.create_task(pipe_input())
        
        # 1-second chunk of 48kHz Stereo 16-bit PCM (192,000 bytes)
        one_sec_bytes = 48000 * 2 * 2
        buffer = b''
        whisper_buffer = []
        
        out_file = output_path.with_suffix('.txt')
        out_file.parent.mkdir(parents=True, exist_ok=True)
        
        with open(out_file, 'a', encoding='utf-8') as f:
            f.write(f"--- Transcription for {title} ---\n\n")
            
        while True:
            chunk = await process.stdout.read(8192)
            if not chunk:
                break
                
            buffer += chunk
            while len(buffer) >= one_sec_bytes:
                audio_bytes = buffer[:one_sec_bytes]
                buffer = buffer[one_sec_bytes:]
                
                # 1. Decode to 48kHz Stereo float64
                # Shape: (48000, 2)
                audio_array_1sec = np.frombuffer(audio_bytes, dtype=np.int16).reshape(-1, 2).astype(np.float64) / 32768.0
                
                # 2. Run custom acoustic analysis (1-second chunk)
                asyncio.create_task(self._run_acoustic_analysis(audio_array_1sec))
                
                # 3. Accumulate for Whisper
                whisper_buffer.append(audio_array_1sec)
                
                if len(whisper_buffer) >= 30:
                    # We have 30 seconds of audio
                    thirty_sec_array = np.concatenate(whisper_buffer, axis=0)
                    whisper_buffer = []
                    await self._process_whisper_chunk(thirty_sec_array, out_file)
                
        # Process remaining buffer
        if len(buffer) > 0:
            # Handle final partial 1-second chunk if any
            audio_array_partial = np.frombuffer(buffer, dtype=np.int16).reshape(-1, 2).astype(np.float64) / 32768.0
            asyncio.create_task(self._run_acoustic_analysis(audio_array_partial))
            whisper_buffer.append(audio_array_partial)
            
        if len(whisper_buffer) > 0:
            final_array = np.concatenate(whisper_buffer, axis=0)
            await self._process_whisper_chunk(final_array, out_file)
            
        await input_task
        await process.wait()

    async def _run_acoustic_analysis(self, audio_array: np.ndarray):
        """
        Hook for custom acoustic analysis.
        Expects a float64 array of shape (N, 2) at 48kHz.
        """
        # TODO: Implement your custom analysis logic here
        # Example: heat_map = compress_to_macro_windows(audio_array)
        pass

    async def _process_whisper_chunk(self, audio_array: np.ndarray, out_file: Path):
        """
        Downsamples the 48kHz stereo float64 array to 16kHz mono float32 and transcribes.
        """
        # 1. Stereo to Mono (average the two channels)
        mono_array = np.mean(audio_array, axis=1)
        
        # 2. Downsample 48kHz -> 16kHz (factor of 3)
        # Using scipy.signal.resample for high quality anti-aliasing
        num_samples = len(mono_array) // 3
        if num_samples == 0:
            return
            
        resampled_array = scipy.signal.resample(mono_array, num_samples)
        
        # 3. Convert to float32
        final_16k_mono = resampled_array.astype(np.float32)
        
        def run_transcription():
            segments, info = self.model.transcribe(final_16k_mono, beam_size=5, language="ja")
            return list(segments)
            
        segments = await asyncio.to_thread(run_transcription)
        
        if segments:
            with open(out_file, 'a', encoding='utf-8') as f:
                for segment in segments:
                    text = segment.text.strip()
                    if text:
                        f.write(f"{text}\n")
                        print(f"[TRANSCRIPT {out_file.stem[:20]}] {text}")
