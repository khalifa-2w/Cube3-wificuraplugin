from UM.i18n import i18nCatalog
from . import Cube3WifiSender

catalog = i18nCatalog("cura")


def getMetaData():
    return {}


def register(app):
    ext = Cube3WifiSender.Cube3WifiSender()
    net_plugin = Cube3WifiSender.Cube3NetworkOutputDevicePlugin(ext)
    return {
        "extension": ext,
        "output_device": net_plugin,
    }
