import os
import asyncio
import logging
import numpy as np
from pathlib import Path
import aiohttp
from faster_whisper import WhisperModel

class Transcriber:
    def __init__(self, model_size="base"):
        logging.info(f"Loading faster-whisper {model_size} model...")
        # device="cpu" is safer for general compatibility, int8 to reduce memory
        self.model = WhisperModel(model_size, device="cpu", compute_type="int8")

    async def transcribe_stream(self, stream_response: aiohttp.ClientResponse, output_path: Path, rj_id: str, title: str, prog: any, file_task: any, main_task: any):
        """
        Pipes data from aiohttp response into ffmpeg for decoding,
        then reads PCM and transcribes in chunks.
        """
        cmd = [
            'ffmpeg',
            '-y',
            '-i', 'pipe:0',
            '-f', 's16le',
            '-acodec', 'pcm_s16le',
            '-ar', '16000',
            '-ac', '1',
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
        
        # Buffer 30 seconds of 16kHz mono 16-bit PCM (960,000 bytes)
        chunk_size = 16000 * 2 * 30
        buffer = b''
        out_file = output_path.with_suffix('.txt')
        out_file.parent.mkdir(parents=True, exist_ok=True)
        
        with open(out_file, 'a', encoding='utf-8') as f:
            f.write(f"--- Transcription for {title} ---\n\n")
            
        while True:
            chunk = await process.stdout.read(8192)
            if not chunk:
                break
                
            buffer += chunk
            if len(buffer) >= chunk_size:
                audio_data = buffer[:chunk_size]
                buffer = buffer[chunk_size:]
                await self._process_chunk(audio_data, out_file)
                
        if len(buffer) > 0:
            await self._process_chunk(buffer, out_file)
            
        await input_task
        await process.wait()

    async def _process_chunk(self, audio_bytes: bytes, out_file: Path):
        if len(audio_bytes) < 3200: # Ignore tiny chunks < 0.1s
            return
            
        # Convert bytes to float32 numpy array normalized to [-1.0, 1.0]
        audio_array = np.frombuffer(audio_bytes, dtype=np.int16).astype(np.float32) / 32768.0
        
        def run_transcription():
            # Transcription language fixed to Japanese since it's ASMR.ONE
            segments, info = self.model.transcribe(audio_array, beam_size=5, language="ja")
            return list(segments)
            
        segments = await asyncio.to_thread(run_transcription)
        
        if segments:
            with open(out_file, 'a', encoding='utf-8') as f:
                for segment in segments:
                    text = segment.text.strip()
                    if text:
                        f.write(f"{text}\n")
                        # Output directly to terminal to show streaming progress
                        print(f"[TRANSCRIPT {out_file.stem[:20]}] {text}")
