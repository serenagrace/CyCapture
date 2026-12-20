# CyCapture

Capture-card video/audio and shared media rings for Cynthia.

## Getting started

Use a compatible Cynthia 2.x release and Python 3.11. Install `ffmpeg`,
`v4l-utils`, and `usbutils`, then merge into `plugins.toml` and restart:

```toml
plugins = ["serenagrace/cycapture"]
```

Install through Cynthia's non-root environment. Configure the existing `uvc`
and `audio` sections; verify device access with `v4l2-ctl --list-devices`.

## FAQ

**USB reset or custom audio?** Set `ELGATO_USB_ID` and, optionally,
`AUDIO_DEVICE` in Cynthia's private working-directory `.env`.

**Does this provide a viewer or shiny detection?** No. Add CyStream for browser
streaming or CyCV for scene matching and supported hunts.

[Capture guide](https://serenegrace.io/docs/cynthia/plugins/cycapture/).
Licensed under [GPL-3.0-or-later](LICENSE).
