# The ASGI app both servers run (`daphne app:application`), and the Channels
# worker (`django-admin runworker tasks`): HTTP views for sessions and for
# sending to a group, websocket consumers joined to a group on either channel
# layer, and a background consumer on the `tasks` channel.
import os

from django.core.asgi import get_asgi_application

django_asgi_app = get_asgi_application()

from asgiref.sync import async_to_sync  # noqa: E402
from channels.consumer import SyncConsumer  # noqa: E402
from channels.generic.websocket import AsyncJsonWebsocketConsumer  # noqa: E402
from channels.layers import get_channel_layer  # noqa: E402
from channels.routing import ChannelNameRouter, ProtocolTypeRouter, URLRouter  # noqa: E402
from django.core.cache import cache  # noqa: E402
from django.http import JsonResponse  # noqa: E402
from django.urls import path  # noqa: E402

SERVER = os.environ.get("SERVER_NAME", "?")


async def send(request):
    """Sends `text` to `group` on the channel layer named `alias`."""
    layer = get_channel_layer(request.GET.get("alias", "default"))
    await layer.group_send(request.GET["group"], {"type": "chat.message", "text": request.GET["text"], "via": SERVER})
    return JsonResponse({"sent": True, "server": SERVER})


def session_set(request):
    for key, value in request.GET.items():
        request.session[key] = value
    return JsonResponse({"server": SERVER})


def session_get(request):
    return JsonResponse({"server": SERVER, "values": {k: request.session.get(k) for k in request.GET}})


urlpatterns = [
    path("send", send),
    path("session/set", session_set),
    path("session/get", session_get),
]


class RoomConsumer(AsyncJsonWebsocketConsumer):
    """Joins the group in its URL; relays what the group gets to the client."""

    async def connect(self):
        self.group = self.scope["url_route"]["kwargs"]["group"]
        await self.channel_layer.group_add(self.group, self.channel_name)
        await self.accept()
        await self.send_json({"hello": self.channel_name, "server": SERVER})

    async def disconnect(self, code):
        await self.channel_layer.group_discard(self.group, self.channel_name)

    async def receive_json(self, content):
        if content.get("leave"):
            await self.channel_layer.group_discard(self.group, self.channel_name)
            await self.send_json({"left": self.group})

    async def chat_message(self, event):
        await self.send_json({"text": event["text"], "via": event.get("via"), "server": SERVER})


class PubSubRoomConsumer(RoomConsumer):
    channel_layer_alias = "pubsub"


class TaskConsumer(SyncConsumer):
    """Runs in `runworker`: doubles a value and leaves it in the cache."""

    def task_run(self, message):
        cache.set(message["key"], message["value"] * 2)
        async_to_sync(self.channel_layer.group_send)(
            message["reply_to"], {"type": "chat.message", "text": f"done {message['key']}", "via": "worker"}
        )


application = ProtocolTypeRouter({
    "http": django_asgi_app,
    "websocket": URLRouter([
        path("ws/room/<str:group>/", RoomConsumer.as_asgi()),
        path("ws/pubsub/<str:group>/", PubSubRoomConsumer.as_asgi()),
    ]),
    "channel": ChannelNameRouter({"tasks": TaskConsumer.as_asgi()}),
})
