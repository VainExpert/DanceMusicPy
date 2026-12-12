
"""Tkinter prototype for identifying a song and showing matching dances."""

from tkinter import *
import os
import time

import asyncio
from shazamio import Shazam

import sounddevice as sd
import soundfile as sf

import httpx

from helpers.MusicBG import *
from PIL import Image

samplerate = 44100  # Hertz
duration = 12  # seconds
filename = 'recorded.wav'

API_URL = os.getenv("DANCEMUSIC_API_URL", "https://songs2dance2.vain-software.de").rstrip("/")


#Define Window
window = Tk()
window.title("Tanz zu deiner Musik")
window.geometry("450x400")

MusicUIBG()

BackgroundImage = PhotoImage(file='MusicNote.png')
BackGroundCanvas = Canvas(window, width=450, height=400, background='white')
BGIMG = BackGroundCanvas.create_image(225, 200, image=BackgroundImage, anchor='center')

Interpret = Label(window, text="Interpret: ", background='white')
Interpret.place(height=25, x=100, y=45)

Song = Label(window, text="Songtitle: ", background='white')
Song.place(height=25, x=100, y=70)


artistIn = Entry(window)
titleIn = Entry(window)
artistIn.place(height=25, x=200, y=45)
titleIn.place(height=25, x=200, y=70)

WelcomeText = BackGroundCanvas.create_text(225, 25, font=('calibri', 25, 'bold'), text="Willkommen")
InfoText = BackGroundCanvas.create_text(225, 150, font=('calibri', 15, 'bold'), text=" ")


def handleInputBtt():
    """Handle manual artist/title lookup from the entry fields."""

    BackGroundCanvas.itemconfigure(WelcomeText, text="Programm arbeitet")
    window.update_idletasks()

    artist = artistIn.get()
    title = titleIn.get()
    
    information = [title, artist]
    
    InputMain(information)

def handleRecordBtt():
    """Handle audio recording lookup from the microphone button."""

    BackGroundCanvas.itemconfigure(WelcomeText, text="Programm arbeitet")
    window.update_idletasks()

    loop = asyncio.new_event_loop()
    loop.run_until_complete(RecordMain())
    loop.close()

def ChangeInfoText(output, number):
    """Update the status text, optionally animating with trailing dots."""
    
    if number == 0:
        BackGroundCanvas.itemconfigure(InfoText, text=output)
        window.update_idletasks()
        return
        
    else:
        BackGroundCanvas.itemconfigure(InfoText, text=output)
        window.update_idletasks()
        output += "."
        time.sleep(1)
        BackGroundCanvas.after(500, ChangeInfoText(output, number-1))
        


def FormatDances(dances):
    """Render the catalog's dance names and ratings."""
    return " oder\n".join(f"{dance['name']} ({dance['rating']}/10)" for dance in dances)


def GetDances(artist, title):
    """Read the song and its dances from the DanceMusic API."""
    response = httpx.post(
        f"{API_URL}/api/v1/songs/lookup",
        json={"artist": artist, "title": title},
        timeout=15.0,
    )
    response.raise_for_status()
    return response.json()["song"]


async def recordAudio():
    """Record a short microphone sample to the configured WAV file."""

    mydata = sd.rec(int(samplerate * duration), samplerate=samplerate,
                channels=2, blocking=True)
    sf.write(filename, mydata, samplerate)

async def recognize_song():
    """Ask Shazam to identify the recorded sample."""

    shazam = Shazam()
    out = await shazam.recognize_song(filename)

    try:
        information = [out['track']['title'], out['track']['subtitle']]
        return information

    except KeyError:
    	return []



async def RecordMain():
    """Record audio, recognize the song, and feed it into the lookup flow."""

    ChangeInfoText("Aufnahme", 3)
    await recordAudio()
    information = await recognize_song()

    if information == []:
        ChangeInfoText("Kein Song gefunden!", 0)
        return

    InputMain(information)


def InputMain(information):
    """Look up the identified song and display its dance suggestions."""
    ChangeInfoText("Analysiere", 3)
    title, artist = (value.strip() for value in information)
    if not title or not artist:
        ChangeInfoText("Bitte Titel und Interpret eingeben.", 0)
        return
    try:
        song = GetDances(artist, title)
    except httpx.HTTPStatusError as error:
        messages = {
            404: "Song nicht in Datenbank enthalten!",
            409: "Mehrere passende Aufnahmen gefunden.",
        }
        ChangeInfoText(messages.get(error.response.status_code, "Datenbank nicht erreichbar!"), 0)
        return
    except httpx.RequestError:
        ChangeInfoText("Datenbank nicht erreichbar!", 0)
        return

    dances = FormatDances(song["dances"])
    BackGroundCanvas.itemconfigure(WelcomeText, text="Fertig")
    if not dances:
        ChangeInfoText("Keine Tanzempfehlungen für diesen Song.", 0)
        return
    ChangeInfoText(" ", 0)
    BackGroundCanvas.create_text(
        225, 200, font=('calibri', 15, 'bold'), justify='center',
        text=f"Zu {song['title']} von {song['artist']['name']}\n kann\n {dances} getanzt werden",
    )


recordBtt = Button(window, text="Aufnahme starten", command=handleRecordBtt)
recordBtt.place(height=25, x=220, y=95)

InButton = Button(window, text="Eingabe", command=handleInputBtt)
InButton.place(height=25, x=100, y=95)

BackGroundCanvas.pack(expand=True)

window.mainloop()

