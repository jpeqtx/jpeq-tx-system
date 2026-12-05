# JPEQ TX System

JPEQ receives Japanese disaster information (earthquakes, tsunami, weather
warnings, typhoons, river floods, volcanoes, EEW and J-Alert) from internet
sources, converts it to English, and distributes it over Meshtastic (LoRa and
MQTT) and Discord, so that people who cannot read Japanese can still receive
disaster information in an emergency.

## DM Query Commands

You can ask JPEQ for information by direct message (DM) on Meshtastic.
Send a command such as `#EQ5` as a DM to the JPEQ node, and JPEQ replies by DM
with the latest earthquakes. Weather warnings, tsunami history, typhoons,
river floods and volcanoes can be queried the same way.

Details:

- English: [DM_COMMANDS.md](DM_COMMANDS.md)
- 日本語: [DM_COMMANDS_JA.md](DM_COMMANDS_JA.md)
