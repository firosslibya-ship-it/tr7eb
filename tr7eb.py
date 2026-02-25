from __future__ import unicode_literals
import time
import websockets
import requests
from bs4 import BeautifulSoup
import asyncio
import json
import random
import base64
import os
from urllib.parse import urlencode
import pytesseract
import textwrap
from io import BytesIO
import string
from urllib.parse import urlencode, urlunparse
from urllib.request import urlopen, Request
import urllib
from datetime import datetime, timedelta
import re
import uuid
import json
import time
import traceback
import websockets
import asyncio
from datetime import datetime
# في بداية الملف مع باقي الاستيرادات
from websockets.exceptions import ConnectionClosed
import aiohttp
from urllib.parse import quote
# ============== نظام إدارة الاتصالات المنفصلة ==============
class ConnectionManager:
    """مدير اتصالات البوتات - كل بوت باتصال منفصل"""
    
    def __init__(self):
        self.bot_connections = {}  # {bot_username: connection_data}
        self.main_bot_connection = None
        self.connection_locks = {}  # {bot_username: asyncio.Lock}
        self.reconnect_queues = asyncio.Queue()
        self.connection_attempts = {}  # تتبع محاولات الاتصال
        
    def get_lock(self, bot_username):
        """الحصول على قفل خاص بكل بوت"""
        if bot_username not in self.connection_locks:
            self.connection_locks[bot_username] = asyncio.Lock()
        return self.connection_locks[bot_username]
    
    async def create_isolated_connection(self, bot_username):
        """إنشاء اتصال منفصل لكل بوت"""
        try:
            # التحقق من وجود اتصال سابق وإغلاقه
            await self.close_bot_connection(bot_username)
            
            # كل بوت يتصل بشكل مستقل
            ws = await websockets.connect(
                MKATLCHATP,
                ping_interval=25,
                ping_timeout=40,
                close_timeout=20,
                max_size=2**21
            )
            
            # تسجيل الاتصال الجديد
            self.bot_connections[bot_username] = {
                'ws': ws,
                'connected_at': time.time(),
                'last_activity': time.time(),
                'status': 'connected',
                'reconnect_attempts': 0,
                'rooms': []
            }
            
            # إعادة تعيين محاولات الاتصال
            self.connection_attempts[bot_username] = 0
            
            print(f"✅ [{bot_username}] اتصال منفصل تم إنشاؤه")
            return ws
            
        except Exception as e:
            print(f"❌ [{bot_username}] فشل إنشاء اتصال: {str(e)}")
            return None
    
    async def close_bot_connection(self, bot_username):
        """إغلاق اتصال بوت معين فقط"""
        async with self.get_lock(bot_username):
            if bot_username in self.bot_connections:
                try:
                    ws = self.bot_connections[bot_username]['ws']
                    await ws.close()
                    print(f"🔌 [{bot_username}] تم إغلاق الاتصال")
                except Exception as e:
                    print(f"⚠️ [{bot_username}] خطأ أثناء إغلاق الاتصال: {str(e)}")
                finally:
                    del self.bot_connections[bot_username]
    
    def is_bot_connected(self, bot_username):
        """التحقق من اتصال بوت معين"""
        return bot_username in self.bot_connections
    
    def get_bot_ws(self, bot_username):
        """الحصول على WebSocket لبوت معين"""
        if bot_username in self.bot_connections:
            return self.bot_connections[bot_username]['ws']
        return None
    
    async def monitor_bot_health(self, bot_username):
        """مراقبة بوت معين بشكل منفصل"""
        while bot_username in self.bot_connections:
            try:
                conn_data = self.bot_connections.get(bot_username)
                if not conn_data:
                    break
                
                # فحص الاتصال كل 30 ثانية
                if time.time() - conn_data['last_activity'] > 30:
                    try:
                        await conn_data['ws'].ping()
                        conn_data['last_activity'] = time.time()
                        print(f"💓 [{bot_username}] ping ناجح")
                    except Exception as e:
                        print(f"⚠️ [{bot_username}] فشل ping: {str(e)}")
                        await self.handle_bot_disconnect(bot_username)
                        break
                
                await asyncio.sleep(25)
                
            except Exception as e:
                print(f"⚠️ [{bot_username}] خطأ في المراقبة: {str(e)}")
                await asyncio.sleep(5)
    
    async def handle_bot_disconnect(self, bot_username):
        """معالجة انقطاع بوت معين فقط"""
        print(f"🔄 [{bot_username}] معالجة انقطاع الاتصال...")
        
        # زيادة عداد المحاولات
        attempts = self.connection_attempts.get(bot_username, 0) + 1
        self.connection_attempts[bot_username] = attempts
        
        # إغلاق الاتصال القديم
        await self.close_bot_connection(bot_username)
        
        # إعادة الاتصال بشكل منفصل إذا كان البوت لا يزال موجوداً
        if bot_username in SUB_BOTS and not SUB_BOTS.get(bot_username, {}).get('is_deleted', False):
            bot_data = SUB_BOTS[bot_username]
            rooms = list(bot_data.get('rooms', {}).keys())
            
            if rooms:
                # تأخير متزايد
                wait_time = min(5 * attempts, 60)
                print(f"⏳ [{bot_username}] انتظار {wait_time} ثواني قبل إعادة الاتصال (محاولة {attempts})")
                
                asyncio.create_task(
                    self.reconnect_bot_isolated(
                        bot_username, 
                        bot_data['password'], 
                        rooms[0],
                        bot_data.get('silent', False),
                        attempts
                    )
                )
        else:
            # البوت محذوف، إزالة من tracking
            self.connection_attempts.pop(bot_username, None)
    
    async def reconnect_bot_isolated(self, username, password, initial_room, is_silent, attempts):
        """إعادة اتصال بوت واحد بشكل منفصل"""
        try:
            # انتظار التأخير
            wait_time = min(5 * attempts, 60)
            await asyncio.sleep(wait_time)
            
            # محاولة إعادة الاتصال
            ws = await self.create_isolated_connection(username)
            if ws:
                # تسجيل الدخول
                await login(ws, username, password)
                
                # انتظار رد تسجيل الدخول
                try:
                    response = await asyncio.wait_for(ws.recv(), timeout=10)
                    data = json.loads(response)
                    
                    if data.get('type') == 'success':
                        print(f"✅ [{username}] إعادة اتصال ناجحة")
                        
                        # تحديث البروفايل
                        try:
                            master_username = MASTER_ACCOUNT
                            if username in SUB_BOTS and initial_room in SUB_BOTS[username].get('rooms', {}):
                                master_username = SUB_BOTS[username]['rooms'][initial_room].get('master', MASTER_ACCOUNT)
                            
                            profile_html = generate_bot_profile(username, is_silent, initial_room, master_username)
                            await update_profile(ws, profile_html)
                        except:
                            pass
                        
                        # الانضمام للغرفة
                        await join_group(ws, initial_room)
                        
                        # تحديث البيانات
                        if username in self.bot_connections:
                            self.bot_connections[username]['reconnect_attempts'] = 0
                            self.bot_connections[username]['last_activity'] = time.time()
                            if initial_room not in self.bot_connections[username]['rooms']:
                                self.bot_connections[username]['rooms'].append(initial_room)
                        
                        # إعادة تعيين محاولات الاتصال
                        self.connection_attempts[username] = 0
                        
                        # بدء معالجة رسائل هذا البوت بشكل منفصل
                        asyncio.create_task(
                            self.process_bot_messages_isolated(username, ws, is_silent)
                        )
                        
                except asyncio.TimeoutError:
                    print(f"⏰ [{username}] مهلة تسجيل الدخول في إعادة الاتصال")
                    await self.close_bot_connection(username)
                    
        except Exception as e:
            print(f"❌ [{username}] فشل إعادة الاتصال: {str(e)}")
    
    async def process_bot_messages_isolated(self, bot_username, ws, is_silent):
        """معالجة رسائل بوت معين بشكل منفصل"""
        bot_rooms = []
        rejoin_attempts = {}
        
        print(f"📡 [{bot_username}] بدء معالجة الرسائل...")
        
        while bot_username in self.bot_connections:
            try:
                # كل بوت له timeout خاص به
                payload = await asyncio.wait_for(ws.recv(), timeout=45)
                data = json.loads(payload)
                handler = data.get('handler', '')
                
                # تحديث آخر نشاط
                if bot_username in self.bot_connections:
                    self.bot_connections[bot_username]['last_activity'] = time.time()
                
                # معالجة الحدث
                if handler == 'room_event':
                    await handle_room_event(ws, data, bot_username, is_silent, bot_rooms, rejoin_attempts)
                elif handler == 'profile_other':
                    await handle_profile_response(ws, data, bot_username)
                elif handler == 'chat_message':
                    # رسالة خاصة للبوت
                    await handle_sub_bot_private_message(ws, data, bot_username, is_silent)
                
            except asyncio.TimeoutError:
                # Timeout عادي - نستمر
                continue
            except websockets.exceptions.ConnectionClosed:
                print(f"🔌 [{bot_username}] انقطع الاتصال في معالجة الرسائل")
                await self.handle_bot_disconnect(bot_username)
                break
            except json.JSONDecodeError:
                print(f"⚠️ [{bot_username}] خطأ في JSON")
                continue
            except Exception as e:
                print(f"⚠️ [{bot_username}] خطأ في معالجة الرسالة: {str(e)}")
                continue
# إنشاء المدير العام
conn_manager = ConnectionManager()


# الثوابت
MKATLCHATP = "wss://chatp.net:5333/server"
FILE_UPLOAD_URL = "https://cdn.talkinchat.com/post.php"
LIVE_CRIC_SCORE_URL = "https://sports.ndtv.com/cricket/live-scores"
BOTS_DATA_FILE = "sub_bots_data.json"
TWEETS_FILE = "tweets_data.json"
POINTS_FILE = "games_points.json"
INVESTMENT_DATA_FILE = "investment_data.json"
RESTAURANT_DATA_FILE = "restaurant_data.json"
COOLDOWN_FILE = "user_cooldowns.json"
QUESTIONS_FILE = "s.txt"
WELCOME_FILE = "welcome_messages.json"  # ملف رسائل الترحيب
TWEET_EXPIRY_HOURS = 3
MAX_REJOIN_ATTEMPTS = 30
TREASURE_INTERVAL = 1000  # 3 دقائق
GUESS_NUMBER_REWARD = 100
RESTAURANT_COOLDOWN = 300  # 5 دقائق

# أضف في قسم الثوابت (مع المتغيرات الأخرى)

# نظام التحكم في الألعاب
GAME_CONTROL_FILE = "game_control.json"
GAME_CONTROL = {}  # {bot_username: {room: {"games": bool, "dragon": bool, "treasure": bool}}}

# نظام الحماية من الحسابات الجديدة والوهمية
PROTECTION_SETTINGS_FILE = "protection_settings.json"
PROTECTION_SETTINGS = {}  # {room: {"enabled": bool, "min_days": int, "block_no_photo": bool}}
PROTECTION_LOG_FILE = "protection_log.json"

# إضافة في قسم الثوابت
ROOM_MASTERS_FILE = "room_masters.json"
ROOM_MASTERS = {}  # {bot_username: {room: [master1, master2, ...]}}

######### Handlers #########
TTT = "t_role"
USERR = "t_username"
HANDLER_LOGIN = "login"
HANDLER_MKATL_EVENT = "login_event"
HANDLER_ROOM_JOIN = "room_join"
HANDLER_ROOM_LEAVE = "room_leave"
TARGET_ROLE_MEMBER = "member"
TARGET_ROLE_RESET_IP = "reset_ip"
TARGET_ROLE_NONE = "none"
ROLE = "role"
######### Handlers #########
TTT = "t_role"
USERR = "t_username"
TARGET_ROLE_MEMBER = "member"
TARGET_ROLE_KICK = "kick"
TARGET_ROLE_OUTCAST = "outcast"
TARGET_ROLE_BANED = "baned"
TARGET_ROLE_NONE = "none"
ROLE = "role"
TARGET_ROLE_ADMIN = "admin"
TARGET_ROLE_OWNER = "owner"
HANDLER_ROOM_OWNER = "room_owner"
HANDLER_ROOM_ADMIN = "room_admin"
HANDLER_ROOM_OUTCAST = "room_outcast"
CHANGE_ROLE = "change_role"
ASHRF_ID = "user_id"
HANDLER_LOGIN = "login"
HANDLER_MKATL_EVENT = "login_event"
HANDLER_ROOM_JOIN = "room_join"
HANDLER_ROOM_LEAVE = "room_leave"
HANDLER_ROOM_EVENT = "room_event"
HANDLER_ROOM_MESSAGE = "room_message"
HANDLER_CHAT_MESSAGE = "chat_message"
HANDLER_PROFILE_OTHER = "profile_other"
HANDLER_PROFILE_UPDATE = "profile_update"
ROOM = "room"

# نظام لعبة اختلاف
DIFFERENCE_GAME_FILE = "difference_game.json"
DIFFERENCE_GAMES = {}  # {room: {"emojis": list, "correct_line": int, "player": str, "start_time": float, "attempts": int}}
DIFFERENCE_EMOJIS = [
    ["😀", "😃", "😄", "😁", "😆", "😅", "😂", "🤣", "😊", "😇"],
    ["🐶", "🐱", "🐭", "🐹", "🐰", "🦊", "🐻", "🐼", "🐨", "🐸"],
    ["🍎", "🍐", "🍊", "🍋", "🍌", "🍉", "🍇", "🍓", "🫐", "🍒"],
    ["⚽", "🏀", "🏈", "⚾", "🎾", "🏐", "🏉", "🎱", "🏓", "🏸"],
    ["🚗", "🚕", "🚙", "🚌", "🚎", "🏎️", "🚓", "🚑", "🚒", "🚐"],
    ["❤️", "🧡", "💛", "💚", "💙", "💜", "🖤", "🤍", "🤎", "💔"],
    ["⭐", "🌟", "✨", "💫", "⭐️", "🌠", "🌌", "🌙", "☀️", "🌈"],
    ["🎮", "🎲", "🎯", "🎳", "🎰", "🎪", "🎨", "🎭", "🎤", "🎧"],
    ["📱", "💻", "🖥️", "📀", "💾", "📷", "📹", "☎️", "📞", "📟"],
    ["🐠", "🐟", "🐬", "🐳", "🐋", "🦈", "🐙", "🦑", "🐡", "🐠"]
]

COOKING_GAME = {
    "recipes": {
        "pizza": {"name": "بيتزا", "ingredients": ["dough", "cheese", "tomato"], "time": 120, "price": 100},
        "burger": {"name": "برجر", "ingredients": ["bread", "meat", "lettuce"], "time": 90, "price": 80},
        "sushi": {"name": "سوشي", "ingredients": ["rice", "fish", "seaweed"], "time": 180, "price": 150},
        "cake": {"name": "كيك", "ingredients": ["flour", "eggs", "sugar"], "time": 150, "price": 120},
        "pasta": {"name": "باستا", "ingredients": ["pasta", "sauce", "cheese"], "time": 100, "price": 90}
    },
    "ingredients": {
        "dough": {"name": "عجينة", "price": 10},
        "cheese": {"name": "جبن", "price": 15},
        "tomato": {"name": "طماطم", "price": 5},
        "bread": {"name": "خبز", "price": 8},
        "meat": {"name": "لحم", "price": 20},
        "lettuce": {"name": "خس", "price": 3},
        "rice": {"name": "أرز", "price": 7},
        "fish": {"name": "سمك", "price": 25},
        "seaweed": {"name": "أعشاب بحر", "price": 12},
        "flour": {"name": "طحين", "price": 6},
        "eggs": {"name": "بيض", "price": 8},
        "sugar": {"name": "سكر", "price": 4},
        "pasta": {"name": "معكرونة", "price": 9},
        "sauce": {"name": "صلصة", "price": 11}
    },
    "cooking_levels": {
        "beginner": {"success_rate": 60, "multiplier": 1.0},
        "intermediate": {"success_rate": 75, "multiplier": 1.2},
        "expert": {"success_rate": 85, "multiplier": 1.5},
        "master": {"success_rate": 95, "multiplier": 2.0}
    }
}

COOKS = {}  # {username: chef_data}




# إضافة هذه الثوابت بعد الثوابت الأخرى (بعد السطر 30)

# Music system constants
MKATL_AUDIO = 600000  # 10 دقائق بالمللي ثانية
MUSIC_CACHE = {}
LAST_PLAYED_MUSIC = {}
AUDIO_QUEUES = {}
MAX_AUDIO_QUEUE_SIZE = 10
MUSIC_FORMATS = {
    'mp3': {'codec': 'mp3', 'bitrate': '192k'},
    'm4a': {'codec': 'aac', 'bitrate': '192k'},
    'opus': {'codec': 'opus', 'bitrate': '128k'},
    'webm': {'codec': 'opus', 'bitrate': '128k'}
}


# إعدادات الموسيقى
MUSIC_CACHE = {}  # تخزين مؤقت لنتائج البحث
MUSIC_HISTORY = {}  # سجل التشغيل
MUSIC_QUEUE = {}  # قائمة الانتظار {room: [songs]}
MUSIC_COOLDOWN = {}  # تبريد بين الطلبات
MAX_QUEUE_SIZE = 10  # أقصى عدد أغاني في قائمة الانتظار
MUSIC_PROVIDERS = ["youtube", "soundcloud", "spotify"]  # مصادر الموسيقى


# نظام قبول الصداقة التلقائي
AUTO_ACCEPT_FRIENDS = True  # تفعيل/تعطيل النظام
FRIEND_REQUESTS_LOG = "friend_requests_log.json"


# أضف هذا تحت قسم Global variables
ROOM_LIVE_USERS = {}  # {room: set(usernames)} لتتبع المستخدمين لحظياً
USER_PAGINATION = {}   # لتخزين حالة الصفحات عند استخدام .l و .nx



# قائمة المتغيرات العامة
ACTIVE_RACES = {}  # {race_id: race_data}
ROOM_CHALLENGES = {}
CHALLENGE_TIMEOUT = 300
active_treasures = {}  # {room: {bot: str, time: float, winner: str}}
ACTIVE_NUMBER_GAMES = {}
WORD_GAMES = {}
MATH_QUIZZES = {}

# أضف هذا السطر هنا:
MESSAGE_COUNTERS = {}  # {bot_username: {room: {"count": int, "last_reset": float}}}


# أضف هذا في قسم الثوابت



# أضف في الثوابت
SKILLS_SYSTEM = {
    "skills": [
        {
            "id": 1,
            "name": "⚔️ المقاتل",
            "description": "يزيد نقاطك في الألعاب القتالية",
            "max_level": 20,
            "cost_per_level": 50,
            "bonus_per_level": 0.05  # +5% لكل مستوى
        },
        {
            "id": 2,
            "name": "💎 التاجر",
            "description": "يزيد أرباحك من الاستثمارات",
            "max_level": 20,
            "cost_per_level": 75,
            "bonus_per_level": 0.07  # +7% لكل مستوى
        },
        {
            "id": 3,
            "name": "🎯 الصياد",
            "description": "يزيد فرصتك في اصطياد التنانين",
            "max_level": 15,
            "cost_per_level": 100,
            "bonus_per_level": 0.03  # +3% لكل مستوى
        },
        {
            "id": 4,
            "name": "🎁 الهادي",
            "description": "يقلل سعر الهدايا ويزيد قيمتها",
            "max_level": 20,
            "cost_per_level": 60,
            "bonus_per_level": 0.04  # +4% لكل مستوى
        },
        {
            "id": 5,
            "name": "🗺️ المستكشف",
            "description": "يزيد جوائز الرحلات الاستكشافية",
            "max_level": 15,
            "cost_per_level": 80,
            "bonus_per_level": 0.06  # +6% لكل مستوى
        }
    ]
}

USER_SKILLS = {}  # {username: {"skill_id": {"level": int, "xp": int}}}



# أضف في الثوابت
TREASURE_HUNT = {
    "locations": [
        {
            "name": "🏝️ جزيرة الغموض",
            "difficulty": "سهل",
            "time_required": 30,
            "rewards": [
                {"type": "coins", "min": 50, "max": 200},
                {"type": "gift", "id": 1, "chance": 30},
                {"type": "xp", "min": 10, "max": 50}
            ],
            "description": "جزيرة صغيرة تحتوي على أسرار قديمة"
        },
        {
            "name": "⛰️ جبال التنين",
            "difficulty": "متوسط",
            "time_required": 60,
            "rewards": [
                {"type": "coins", "min": 200, "max": 500},
                {"type": "gift", "id": 5, "chance": 20},
                {"type": "xp", "min": 50, "max": 100}
            ],
            "description": "جبال شاهقة تعيش فيها التنانين الأسطورية"
        },
        {
            "name": "🏰 قلعة الأشباح",
            "difficulty": "صعب",
            "time_required": 90,
            "rewards": [
                {"type": "coins", "min": 500, "max": 1000},
                {"type": "gift", "id": 16, "chance": 10},
                {"type": "xp", "min": 100, "max": 200}
            ],
            "description": "قلعة مسكونة بأشباح القرون الوسطى"
        },
        {
            "name": "🌋 بركان النار",
            "difficulty": "صعب جداً",
            "time_required": 120,
            "rewards": [
                {"type": "coins", "min": 1000, "max": 2000},
                {"type": "gift", "id": 20, "chance": 5},
                {"type": "xp", "min": 200, "max": 500}
            ],
            "description": "بركان نشط يحتوي على كنوز نادرة"
        },
        {
            "name": "🌌 مجرة النجوم",
            "difficulty": "أسطوري",
            "time_required": 180,
            "rewards": [
                {"type": "coins", "min": 2000, "max": 5000},
                {"type": "gift", "id": 30, "chance": 1},
                {"type": "xp", "min": 500, "max": 1000}
            ],
            "description": "رحلة بين النجوم بحثاً عن الكنوز الكونية"
        }
    ],
    "cooldown": 300,  # 5 دقائق بين كل رحلة
    "energy_cost": 10  # طاقة مطلوبة لكل رحلة
}

ACTIVE_TREASURE_HUNTS = {}  # {username: {"location": {}, "start_time": timestamp, "status": "active"}}
USER_ENERGY = {}  # {username: {"energy": 100, "last_refill": timestamp}}


# Enhanced connection settings (ADD THIS)
BOT_CONNECTION_SETTINGS = {
    'max_reconnect_attempts': 10,
    'reconnect_strategy': 'exponential',
    'connection_timeout': 45,
    'ping_interval': 30,
    'ping_timeout': 45,
    'health_check_interval': 60,
    'max_messages_per_minute': 100,
    'message_queue_size': 1000,
    'auto_reconnect_delay': 5,
    'max_auto_reconnect_delay': 300
}

# Alert thresholds (ADD THIS)
ALERT_THRESHOLDS = {
    'high_cpu': 80,
    'high_memory': 512,
    'slow_response': 5,
    'high_latency': 1000,
    'queue_warning': 50,
    'queue_critical': 80
}

# Bot protection settings - UPDATE EXISTING (around line 1930):
BOT_PROTECTION_SETTINGS = {
    'max_messages_per_minute': 100,  # Increased from 5 to 100
    'cooldown_between_messages': 1,  # Reduced from 2 to 1
    'random_delay_range': (0.5, 2),  # Reduced range
    'auto_disconnect_hours': 12,     # Increased from 6 to 12
    'message_burst_limit': 10,       # Increased from 3 to 10
    'burst_cooldown': 5,             # Reduced from 10 to 5
    'max_concurrent_connections': 50,
    'connection_timeout': 30,
    'read_timeout': 40,
    'write_timeout': 30
}



# أضف في الثوابت
GIFT_SYSTEM = {
    "gifts": [
        {"id": 1, "name": "❤️ قلب أحمر", "symbol": "❤️", "points": 50},
        {"id": 2, "name": "🌹 وردة", "symbol": "🌹", "points": 100},
        {"id": 3, "name": "🍫 شوكولاتة", "symbol": "🍫", "points": 150},
        {"id": 4, "name": "🎁 هدية", "symbol": "🎁", "points": 200},
        {"id": 5, "name": "💐 باقة ورد", "symbol": "💐", "points": 300},
        {"id": 6, "name": "🍩 دونات", "symbol": "🍩", "points": 75},
        {"id": 7, "name": "☕ قهوة", "symbol": "☕", "points": 80},
        {"id": 8, "name": "🎈 بالون", "symbol": "🎈", "points": 40},
        {"id": 9, "name": "📚 كتاب", "symbol": "📚", "points": 120},
        {"id": 10, "name": "🎵 موسيقى", "symbol": "🎵", "points": 180},
        {"id": 11, "name": "🌟 نجمة", "symbol": "🌟", "points": 250},
        {"id": 12, "name": "🌙 هلال", "symbol": "🌙", "points": 90},
        {"id": 13, "name": "⚽ كرة قدم", "symbol": "⚽", "points": 160},
        {"id": 14, "name": "🎮 لعبة", "symbol": "🎮", "points": 220},
        {"id": 15, "name": "🎨 لوحة فنية", "symbol": "🎨", "points": 350},
        {"id": 16, "name": "💎 ماسة", "symbol": "💎", "points": 500},
        {"id": 17, "name": "📱 هاتف", "symbol": "📱", "points": 400},
        {"id": 18, "name": "💻 لابتوب", "symbol": "💻", "points": 600},
        {"id": 19, "name": "⌚ ساعة", "symbol": "⌚", "points": 450},
        {"id": 20, "name": "👑 تاج", "symbol": "👑", "points": 1000},
        {"id": 21, "name": "🚗 سيارة", "symbol": "🚗", "points": 800},
        {"id": 22, "name": "✈️ طائرة", "symbol": "✈️", "points": 1200},
        {"id": 23, "name": "🏠 منزل", "symbol": "🏠", "points": 1500},
        {"id": 24, "name": "🌴 نخلة", "symbol": "🌴", "points": 130},
        {"id": 25, "name": "🌞 شمس", "symbol": "🌞", "points": 70},
        {"id": 26, "name": "🌈 قوس قزح", "symbol": "🌈", "points": 280},
        {"id": 27, "name": "⛄ رجل ثلج", "symbol": "⛄", "points": 110},
        {"id": 28, "name": "🎄 شجرة عيد", "symbol": "🎄", "points": 320},
        {"id": 29, "name": "🎂 كعكة", "symbol": "🎂", "points": 170},
        {"id": 30, "name": "🍰 كعكة ميلاد", "symbol": "🍰", "points": 420}
    ],
    "cooldown": 30,  # 30 ثانية بين كل هدية
    "daily_limit": 10  # 10 هدايا يومياً
}

USER_GIFTS = {}  # {username: {"sent": [], "received": [], "last_gift_time": timestamp}}


# أضف في قسم الثوابت
DRAGON_DATA = {
    "appearance_interval": 900,  # 15 دقيقة بالثواني
    "hunt_cooldown": 900,  # 15 دقيقة بين كل محاولة اصطياد
    "base_catch_chance": 5,  # 5% فرصة أساسية للاصطياد
    "reward_points": 50000,  # 50,000 نقطة للمنتصر
    "escape_phrases": [
        "يهز رأسه ويضحك عليك 😂",
        "ينفث النار ويهرب 🐉🔥",
        "يختبئ في السحاب ☁️",
        "يطلق زوبعة ويهرب 🌪️",
        "ينظر إليك باستخفاف ويتحول إلى دخان 💨"
    ],
    "catch_phrases": [
        "يسقط أرضاً وينتحر ☠️",
        "يستسلم ويقدم لك كنوزه 💰",
        "يتحول إلى حجر 🗿",
        "يفقد قوته وينهار 💫",
        "يهتف لك: أنت الأقوى! 👑"
    ],
    "animal_rewards": {
        "lion": {"name": "🦁 أسد", "points": 5000},
        "giraffe": {"name": "🦒 زرافة", "points": 3000},
        "eagle": {"name": "🦅 نسر", "points": 2000},
        "snake": {"name": "🐍 ثعبان", "points": 1000}
    },
    "dragon_names": [
        "الناري الأحمر 🔥", 
        "الثلجي الأبيض ❄️",
        "الذهبي الأسطوري 🐉",
        "الظلامي الأسود 🌑",
        "السماوي الأزرق 🌌"
    ]
}

# تخزين بيانات التنين
ACTIVE_DRAGONS = {}  # {room: dragon_data}
DRAGON_COOLDOWNS = {}  # {username: last_hunt_time}



# أنواع الرسائل
MSG_BODY = "body"
MSG_FROM = "from"
MSG_TO = "to"
MSG_TYPE_TXT = "text"
MSG_TYPE_IMG = "image"
MSG_TYPE_AUDIO = "audio"
MSG_URL = "url"
MSG_LENGTH = "length"
ID = "id"
TYPE = "type"

# المعالجات
HANDLER = "handler"
HANDLER_LOGIN = "login"
HANDLER_MKATL_EVENT = "login_event"
HANDLER_ROOM_JOIN = "room_join"
HANDLER_ROOM_LEAVE = "room_leave"
HANDLER_ROOM_EVENT = "room_event"
HANDLER_ROOM_MESSAGE = "room_message"
HANDLER_CHAT_MESSAGE = "chat_message"
HANDLER_PROFILE_OTHER = "profile_other"
HANDLER_PROFILE_UPDATE = "profile_update"


# أنواع الصلاحيات (تضاف مع الثوابت الأخرى)
TARGET_ROLE_OWNER = "owner"
TARGET_ROLE_ADMIN = "admin"
TARGET_ROLE_MEMBER = "member"
TARGET_ROLE_USER = "user"
TARGET_ROLE_KICK = "kick"
TARGET_ROLE_BAN = "ban"
TARGET_ROLE_OUTCAST = "outcast"

# أضف هذه بعد COMPANY_GAMES
REAL_ESTATE_GAMES = {}  # {username: RealEstateEmpire instance}

# نظام إدارة الردود
CUSTOM_REPLIES_FILE = "custom_replies.json"
CUSTOM_REPLIES = {}  # {bot_username: {room: {word: reply}}}


# أنواع المعالجات (تضاف مع الثوابت الأخرى)
HANDLER_ROOM_ADMIN = "room_admin"
HANDLER_ROOM_OUTCAST = "room_outcast"
CHANGE_ROLE = "change_role"

# الصلاحيات
ROLE = "role"
GIFT_LIST = [
    {"id": 1, "name": "❤️ قلب أحمر", "symbol": "❤️"},
    {"id": 2, "name": "🌹 وردة", "symbol": "🌹"},
    {"id": 3, "name": "🍫 شوكولاتة", "symbol": "🍫"},
    {"id": 4, "name": "🎁 هدية", "symbol": "🎁"},
    {"id": 5, "name": "💐 باقة ورد", "symbol": "💐"},
    {"id": 6, "name": "🍩 دونات", "symbol": "🍩"},
    {"id": 7, "name": "☕ قهوة", "symbol": "☕"},
    {"id": 8, "name": "🎈 بالون", "symbol": "🎈"},
    {"id": 9, "name": "📚 كتاب", "symbol": "📚"},
    {"id": 10, "name": "🎵 موسيقى", "symbol": "🎵"},
    {"id": 11, "name": "🌟 نجمة", "symbol": "🌟"},
    {"id": 12, "name": "🌙 هلال", "symbol": "🌙"},
    {"id": 13, "name": "⚽ كرة قدم", "symbol": "⚽"},
    {"id": 14, "name": "🎮 لعبة", "symbol": "🎮"},
    {"id": 15, "name": "🎨 لوحة فنية", "symbol": "🎨"},
    {"id": 16, "name": "💎 ماسة", "symbol": "💎"},
    {"id": 17, "name": "📱 هاتف", "symbol": "📱"},
    {"id": 18, "name": "💻 لابتوب", "symbol": "💻"},
    {"id": 19, "name": "⌚ ساعة", "symbol": "⌚"},
    {"id": 20, "name": "👑 تاج", "symbol": "👑"},
    {"id": 21, "name": "🚗 سيارة", "symbol": "🚗"},
    {"id": 22, "name": "✈️ طائرة", "symbol": "✈️"},
    {"id": 23, "name": "🏠 منزل", "symbol": "🏠"},
    {"id": 24, "name": "🌴 نخلة", "symbol": "🌴"},
    {"id": 25, "name": "🌞 شمس", "symbol": "🌞"},
    {"id": 26, "name": "🌈 قوس قزح", "symbol": "🌈"},
    {"id": 27, "name": "⛄ رجل ثلج", "symbol": "⛄"},
    {"id": 28, "name": "🎄 شجرة عيد", "symbol": "🎄"},
    {"id": 29, "name": "🎂 كعكة", "symbol": "🎂"},
    {"id": 30, "name": "🍰 كعكة ميلاد", "symbol": "🍰"}
]
# بيانات البوت
MAIN_BOT_ID = "txbot"
MAIN_BOT_PWD = "psowrdmkatl0psqq"
MASTER_ACCOUNT = "xmafia"  # الحساب الرئيسي المسموح له بإرسال رسائل للجميع
# إضافة في قسم الثوابت
MASTER_ASSISTANTS = ["سـ♀∫♥∫♂°◦.حلــب.◦°♂∫♥∫♀ــيدة", "_user", "bawa"]
VERIFIED_USERS_FILE = "verified_users.json"
ydl_opts = {
    'format': 'bestaudio/best',
    'quiet': True,
    'extract_flat': True,
    'noplaylist': True,
    'default_search': 'ytsearch',
    'max_downloads': 1,
    'force-ipv4': True,
    'socket-timeout': 30,
    'source_address': '0.0.0.0'
}


# أضف في الثوابت
ACHIEVEMENTS_SYSTEM = {
    "achievements": [
        {
            "id": 1,
            "name": "🎯 المبتدئ",
            "description": "اربح أول 1000 نقطة",
            "condition": {"type": "points", "threshold": 1000},
            "reward": {"points": 500, "gift_id": 1}
        },
        {
            "id": 2,
            "name": "💰 التاجر الذكي",
            "description": "استثمر في 5 أراضي مختلفة",
            "condition": {"type": "lands", "threshold": 5},
            "reward": {"points": 1000, "gift_id": 5}
        },
        {
            "id": 3,
            "name": "🐉 صياد التنين",
            "description": "اصطد تنيناً لأول مرة",
            "condition": {"type": "dragon_hunt", "threshold": 1},
            "reward": {"points": 2000, "gift_id": 16}
        },
        {
            "id": 4,
            "name": "🎁 القلب الطيب",
            "description": "أرسل 10 هدايا",
            "condition": {"type": "gifts_sent", "threshold": 10},
            "reward": {"points": 1500, "gift_id": 4}
        },
        {
            "id": 5,
            "name": "🗺️ المستكشف الشجاع",
            "description": "أكمل 5 رحلات بحث",
            "condition": {"type": "treasure_hunts", "threshold": 5},
            "reward": {"points": 2500, "gift_id": 20}
        },
        {
            "id": 6,
            "name": "⚔️ المحارب الأسطوري",
            "description": "اربح 10 حروب",
            "condition": {"type": "wars_won", "threshold": 10},
            "reward": {"points": 3000, "gift_id": 30}
        },
        {
            "id": 7,
            "name": "🎯 سيد المهارات",
            "description": "طور 3 مهارات للمستوى 10",
            "condition": {"type": "skills_level_10", "threshold": 3},
            "reward": {"points": 4000, "gift_id": 23}
        },
        {
            "id": 8,
            "name": "👑 الملك",
            "description": "احصل على 10000 نقطة",
            "condition": {"type": "points", "threshold": 10000},
            "reward": {"points": 5000, "gift_id": 20}
        }
    ]
}

USER_ACHIEVEMENTS = {}  # {username: [{"achievement_id": int, "earned_at": timestamp, "reward_claimed": bool}]}
# بعد تعريف الألعاب في الثوابت، أضف:

# قواميس الترجمة
CROP_TRANSLATION = {
    "قمح": "wheat",
    "ذرة": "corn",
    "جزر": "carrot", 
    "طماطم": "tomato",
    "فراولة": "strawberry",
    "wheat": "قمح",
    "corn": "ذرة",
    "carrot": "جزر",
    "tomato": "طماطم",
    "strawberry": "فراولة"
}

ANIMAL_TRANSLATION = {
    "أرنب": "rabbit",
    "ثعلب": "fox",
    "غزال": "deer",
    "دب": "bear",
    "أسد": "lion",
    "rabbit": "أرنب",
    "fox": "ثعلب", 
    "deer": "غزال",
    "bear": "دب",
    "lion": "أسد"
}

BUILDING_TRANSLATION = {
    "منزل": "house",
    "متجر": "shop",
    "فندق": "hotel",
    "مصنع": "factory",
    "ناطحة": "skyscraper",
    "ناطحة سحاب": "skyscraper",
    "house": "منزل",
    "shop": "متجر",
    "hotel": "فندق",
    "factory": "مصنع", 
    "skyscraper": "ناطحة سحاب"
}

WORKER_TRANSLATION = {
    "عامل": "basic",
    "عامل ماهر": "skilled",
    "مهندس": "engineer",
    "مدير": "manager",
    "basic": "عامل",
    "skilled": "عامل ماهر",
    "engineer": "مهندس",
    "manager": "مدير"
}

INGREDIENT_TRANSLATION = {
    "عجينة": "dough",
    "جبن": "cheese",
    "طماطم": "tomato",
    "خبز": "bread",
    "لحم": "meat",
    "خس": "lettuce",
    "أرز": "rice",
    "سمك": "fish",
    "أعشاب بحر": "seaweed",
    "طحين": "flour",
    "بيض": "eggs",
    "سكر": "sugar",
    "معكرونة": "pasta",
    "صلصة": "sauce",
    "dough": "عجينة",
    "cheese": "جبن",
    "tomato": "طماطم",
    "bread": "خبز",
    "meat": "لحم",
    "lettuce": "خس",
    "rice": "أرز",
    "fish": "سمك",
    "seaweed": "أعشاب بحر",
    "flour": "طحين",
    "eggs": "بيض",
    "sugar": "سكر",
    "pasta": "معكرونة",
    "sauce": "صلصة"
}

RECIPE_TRANSLATION = {
    "بيتزا": "pizza",
    "برجر": "burger",
    "سوشي": "sushi",
    "كيك": "cake",
    "باستا": "pasta",
    "pizza": "بيتزا",
    "burger": "برجر",
    "sushi": "سوشي",
    "cake": "كيك",
    "pasta": "باستا"
}


import yt_dlp

# إعدادات البوتات الفرعية
SUB_BOTS = {}
SUB_BOT_PREFIX = "sub_"
SILENT_BOT_PREFIX = "silent_"
BOT_WS = {}  # لتتبع اتصالات البوتات
import youtube_dl
# السباقات النشطة
MSG_TYPE_AUDIO = "audio"  # إذا لم يكن مضافاً بالفعل
# الثوابت
LAST_MUSIC_URL = None
last_played_music_url = None


COMPANY_GAME = {
    "starting_capital": 10000,
    "salary_per_worker": 250,  # مخصوم كل 24 ساعة
    "worker_productivity": 50,  # إنتاجية كل عامل يومياً
    "development_costs": {
        "technology": 5000,
        "marketing": 3000,
        "training": 2000,
        "expansion": 10000
    },
    "branch_types": {
        "factory": {"cost": 20000, "workers": 10, "daily_income": 5000},
        "store": {"cost": 15000, "workers": 5, "daily_income": 3000},
        "office": {"cost": 10000, "workers": 3, "daily_income": 2000},
        "warehouse": {"cost": 8000, "workers": 4, "daily_income": 1500}
    },
    "worker_skills": {
        "beginner": 1.0,
        "experienced": 1.5,
        "expert": 2.0,
        "manager": 2.5
    }
}


EMPLOYEE_SYSTEM = {
    "types": [
        {"name": "👷 عامل إنتاج", "salary": 200, "skill": "beginner"},
        {"name": "👨‍💼 موظف مبيعات", "salary": 300, "skill": "experienced"},
        {"name": "👩‍🔬 باحث تطوير", "salary": 500, "skill": "expert"},
        {"name": "👨‍💼 مدير قسم", "salary": 800, "skill": "manager"}
    ],
    "training_cost": 1000,
    "promotion_bonus": 500,
    "max_employees_per_branch": 20
}


REALISTIC_FEATURES = {
    "market_fluctuations": True,  # تقلبات السوق
    "employee_satisfaction": True,  # رضا الموظفين
    "tax_system": True,  # نظام الضرائب
    "competition": True,  # منافسة مع لاعبين
    "random_events": True,  # أحداث عشوائية
    "economic_crises": True,  # أزمات اقتصادية
    "technological_advancement": True  # تطور تكنولوجي
}



# ألعاب جديدة
HANGMAN_GAMES = {}  # {room: {word: str, guessed: list, tries: int, creator: str}}
TRUTH_OR_DARE = {}  # {room: {current_player: str, questions: list}}
TIC_TAC_TOE_GAMES = {}  # {room: {board: list, players: list, current_player: int}}
MEMORY_GAMES = {}  # {room: {cards: list, revealed: list, players: dict}}


ACTIVE_RACES = {}  # {race_id: race_data}
MESSAGE_COUNTERS = {}  # {bot_username: {room: {"count": int, "last_reset": float}}}
class Race:
    def __init__(self, room1, bot1, player1, room2=None, bot2=None, player2=None):
        self.id = f"race_{int(time.time())}"
        self.room1 = room1
        self.bot1 = bot1
        self.player1 = player1
        self.horse_name1 = None
        self.room2 = room2
        self.bot2 = bot2
        self.player2 = player2
        self.horse_name2 = None
        self.started = False
        self.winner = None
        
    def add_opponent(self, room, bot, player):
        self.room2 = room
        self.bot2 = bot
        self.player2 = player
        self.horse_name2 = random.choice(HORSE_NAMES)
        
    def is_ready(self):
        return self.room2 is not None
        
    def is_ready(self):
        return self.room2 is not None
HORSE_NAMES = [
    "الصاعقة", "البرق", "الزعيم", "الأسطوري", "الطائر", 
    "الوحش", "الخارق", "الملك", "الفاتح", "السهم"
]

# تحديات بين الغرف
ROOM_CHALLENGES = {}
CHALLENGE_TIMEOUT = 300

# نظام الكنز
active_treasures = {}  # {room: {bot: str, time: float, winner: str}}

# ألعاب الأرقام
ACTIVE_NUMBER_GAMES = {}
WORD_GAMES = {}
MATH_QUIZZES = {}

# لعبة المطعم
RESTAURANT_ORDERS = {}
RESTAURANT_MENU = {
    "1": {"name": "بيتزا", "price": 50, "prep_time": 30},
    "2": {"name": "برجر", "price": 30, "prep_time": 20},
    "3": {"name": "سلطة", "price": 20, "prep_time": 10},
    "4": {"name": "مشروب", "price": 10, "prep_time": 5}
}

# نظام التبريد (Cooldown)
USER_COOLDOWNS = {}

# نظام النقاط للألعاب
GAME_POINTS = {
    "race": {
        "win": 50,
        "lose": -20
    },
    "treasure": {
        "win": 500
    },
    "guess_number": {
        "win": 100
    },
    "word_game": {
        "win": 150
    },
    "math_quiz": {
        "win": 200
    },
    "restaurant": {
        "win": 300,
        "order_cost": {
            "1": 50,
            "2": 30,
            "3": 20,
            "4": 10
        }
    },
    "investment": {
        "land_prices": {
            "basic": 1000,
            "premium": 3000,
            "gold": 5000
        },
        "land_yields": {
            "basic": 100,
            "premium": 250,
            "gold": 500
        },
        "sell_rate": 0.5
    },
    "hangman": {
        "win": 150
    },
    "truth_or_dare": {
        "win": 100
    },
    "tic_tac_toe": {
        "win": 200
    },
    "memory_game": {
        "win": 250
    },
    "battleship": {
        "win": 300,
        "lose": -50
    }
}

# 2. ثم تحديثه بالألعاب الجديدة (بعد تعريف GAME_POINTS الأساسي)
GAME_POINTS.update({
    "war": {
        "win_reward": 1000,
        "lose_penalty": 500,
        "cooldown": 300,
        "max_war_duration": 300,
        "min_players": 2,
        "max_players": 10
    },
    "volleyball": {
        "win_reward": 800,
        "lose_penalty": 200,
        "cooldown": 180,
        "max_score": 25,
        "min_players_per_team": 1,
        "max_players_per_team": 3
    },
    "dates": {
        "min_bet": 50,
        "max_bet": 1000,
        "cooldown": 120,
        "types": [
            {"name": "تمر عجوة 🟤", "value": 100, "probability": 30},
            {"name": "تمر خلاص 🟠", "value": 200, "probability": 25},
            {"name": "تمر سكري 🟡", "value": 300, "probability": 20},
            {"name": "تمر مجدول 🟤", "value": 500, "probability": 15},
            {"name": "تمر سكري ممتاز 💎", "value": 1000, "probability": 5},
            {"name": "لا شيء 🌵", "value": 0, "probability": 5}
        ]
    },
    "islamic_treasure": {
        "min_bet": 100,
        "cooldown": 180,
        "treasures": [
            {"name": "عملة ذهبية إسلامية 🪙", "value": 200, "probability": 25},
            {"name": "مخطوطة قرآنية 📜", "value": 500, "probability": 20},
            {"name": "سجادة صلاة 🧎", "value": 300, "probability": 25},
            {"name": "تعويذة 🧿", "value": 150, "probability": 20},
            {"name": "كنز الخلافة 💎", "value": 1000, "probability": 5},
            {"name": "لا شيء 🏜️", "value": 0, "probability": 5}
        ]
    },
    "trade": {
        "min_bet": 200,
        "max_bet": 2000,
        "cooldown": 240,
        "markets": [
            {"name": "سوق الذهب 💰", "multiplier": 2.5, "probability": 20},
            {"name": "سوق البهارات 🌶️", "multiplier": 1.8, "probability": 25},
            {"name": "سوق القماش 👘", "multiplier": 1.5, "probability": 30},
            {"name": "سوق التمور 🌴", "multiplier": 1.2, "probability": 20},
            {"name": "خسارة 📉", "multiplier": 0.7, "probability": 5}
        ]
    },
    "charity": {
        "min_donation": 100,
        "blessings": [
            {"name": "بركة في الرزق 🌾", "multiplier": 1.5, "probability": 30},
            {"name": "زيادة في الصحة 🏥", "multiplier": 2.0, "probability": 20},
            {"name": "سعادة في البيت 🏠", "multiplier": 1.8, "probability": 25},
            {"name": "توفيق في العمل 💼", "multiplier": 1.3, "probability": 20},
            {"name": "أجر عظيم 🕌", "multiplier": 3.0, "probability": 5}
        ]
    },
    "hajj": {
        "cost": 1000,
        "cooldown": 600,
        "rewards": [
            {"name": "حج مبرور 🕋", "value": 2000, "probability": 30},
            {"name": "حج مقبول 🌟", "value": 1500, "probability": 40},
            {"name": "عمرة 🕌", "value": 800, "probability": 20},
            {"name": "ثواب الصدقة 💝", "value": 500, "probability": 10}
        ]
    },
    "bribe": {
        "win": 5421,
        "lose_police": -2000,
        "lose_report": -1000,
        "cooldown": 600
    },
    "travel": {
        "common": 50,
        "rare": 100,
        "epic": 200,
        "legendary": 500
    }
})


# نظام الاستثمار المحسن
INVESTMENT_FEATURES = {
    "land_types": {
        "basic": {
            "name": "عادية",
            "price": 1000,
            "yield": 100,
            "upgrade_cost": 2000,
            "upgrade_to": "premium"
        },
        "premium": {
            "name": "مميزة",
            "price": 3000,
            "yield": 250,
            "upgrade_cost": 3000,
            "upgrade_to": "gold"
        },
        "gold": {
            "name": "ذهبية",
            "price": 5000,
            "yield": 500,
            "upgrade_cost": 0,
            "upgrade_to": None
        }
    },
    "grow_time": 300,  # 5 دقائق
    "max_lands": 5,    # الحد الأقصى للأراضي
    "bonus_levels": {
        3: 1.1,  # 10% زيادة عند امتلاك 3 أراضي
        5: 1.2   # 20% زيادة عند امتلاك 5 أراضي
    }
}

# البروفايل المختصر
PROFILE_HTML = """
<div style="text-align: center; font-family: Arial; color: #333;">
    <h3 style="color: #4a6ea9;">بوت الدردشة</h3>
    <p>بوت تلقائي للغرف</p>
    <p>أتمنى لكم وقتاً ممتعاً!</p>
</div>
"""

# دوال مساعدة
def gen_random_str(length):
    chars = string.ascii_lowercase + string.digits
    return ''.join(random.choice(chars) for _ in range(length))

def save_bots_data():
    try:
        with open(BOTS_DATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(SUB_BOTS, f, ensure_ascii=False, indent=2)
        print("تم حفظ بيانات البوتات بنجاح")
    except Exception as e:
        print(f"خطأ في حفظ بيانات البوتات: {e}")

def load_bots_data():
    global SUB_BOTS
    try:
        if os.path.exists(BOTS_DATA_FILE):
            with open(BOTS_DATA_FILE, 'r', encoding='utf-8') as f:
                SUB_BOTS = json.load(f)
            print("تم تحميل بيانات البوتات بنجاح")
            return True
    except Exception as e:
        print(f"خطأ في تحميل بيانات البوتات: {e}")
    return False

def save_tweets_data(tweets_data):
    try:
        with open(TWEETS_FILE, 'w', encoding='utf-8') as f:
            json.dump(tweets_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ التغريدات: {e}")

def load_tweets_data():
    try:
        if os.path.exists(TWEETS_FILE):
            with open(TWEETS_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        print(f"خطأ في تحميل التغريدات: {e}")
    return []



def load_points_data():
    """تحميل بيانات النقاط من الملف"""
    try:
        if os.path.exists(POINTS_FILE):
            with open(POINTS_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                
                # دمج بيانات السفر مع النقاط
                load_travel_data()
                for username, travel_data in USER_TRAVELS.items():
                    if username not in data:
                        data[username] = {"points": 0, "games": {}}
                    # إضافة نقاط السفر
                    if "travel" not in data[username]["games"]:
                        data[username]["games"]["travel"] = {
                            "wins": len(travel_data.get("visited", [])),
                            "losses": 0,
                            "total_points": travel_data.get("points", 0)
                        }
                
                return data
    except Exception as e:
        print(f"خطأ في تحميل النقاط: {e}")
    return {}

def save_points_data(points_data):
    """حفظ بيانات النقاط إلى الملف"""
    try:
        with open(POINTS_FILE, 'w', encoding='utf-8') as f:
            json.dump(points_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ النقاط: {e}")

def get_user_points(username):
    """الحصول على نقاط المستخدم"""
    points_data = load_points_data()
    return points_data.get(username, {}).get("points", 0)

def update_user_points(username, points_change, game_type=None):
    """تحديث نقاط المستخدم مع تسجيل نوع اللعبة"""
    points_data = load_points_data()
    
    if username not in points_data:
        points_data[username] = {"points": 0, "games": {}}
    
    current_points = points_data[username]["points"]
    new_points = max(0, current_points + points_change)
    points_data[username]["points"] = new_points
    
    if game_type:
        if game_type not in points_data[username]["games"]:
            points_data[username]["games"][game_type] = {
                "wins": 0,
                "losses": 0,
                "total_points": 0
            }
        
        if points_change > 0:
            points_data[username]["games"][game_type]["wins"] += 1
            points_data[username]["games"][game_type]["total_points"] += points_change
        else:
            points_data[username]["games"][game_type]["losses"] += 1
            points_data[username]["games"][game_type]["total_points"] -= abs(points_change)
    
    save_points_data(points_data)
    return new_points

def get_user_stats(username):
    """الحصول على إحصائيات اللعب للمستخدم"""
    points_data = load_points_data()
    if username not in points_data:
        return None
    
    return points_data[username]

def load_investment_data():
    """تحميل بيانات الاستثمار مع ضمان وجود الهيكل الصحيح"""
    try:
        if os.path.exists(INVESTMENT_DATA_FILE):
            with open(INVESTMENT_DATA_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                # نضمن أن كل مستخدم لديه الهيكل الصحيح للبيانات
                for user in data.values():
                    if 'level' not in user:
                        user['level'] = 1
                    if 'xp' not in user:
                        user['xp'] = 0
                    if 'lands' not in user:
                        user['lands'] = []
                    if 'money' not in user:
                        user['money'] = 1000
                    if 'last_claim' not in user:
                        user['last_claim'] = None
                return data
    except Exception as e:
        print(f"خطأ في تحميل بيانات الاستثمار: {e}")
    return {}

def save_investment_data(investment_data):
    try:
        with open(INVESTMENT_DATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(investment_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ بيانات الاستثمار: {e}")

def load_restaurant_data():
    try:
        if os.path.exists(RESTAURANT_DATA_FILE):
            with open(RESTAURANT_DATA_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        print(f"خطأ في تحميل بيانات المطعم: {e}")
    return {}

def save_restaurant_data(restaurant_data):
    try:
        with open(RESTAURANT_DATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(restaurant_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ بيانات المطعم: {e}")

def load_cooldowns():
    try:
        if os.path.exists(COOLDOWN_FILE):
            with open(COOLDOWN_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        print(f"خطأ في تحميل بيانات التبريد: {e}")
    return {}

def save_cooldowns(cooldowns):
    try:
        with open(COOLDOWN_FILE, 'w', encoding='utf-8') as f:
            json.dump(cooldowns, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ بيانات التبريد: {e}")

def check_cooldown(username, game_type):
    cooldowns = load_cooldowns()
    user_cooldowns = cooldowns.get(username, {})
    last_play_time = user_cooldowns.get(game_type, 0)
    
    if time.time() - last_play_time < RESTAURANT_COOLDOWN:
        remaining_time = int(RESTAURANT_COOLDOWN - (time.time() - last_play_time))
        return False, remaining_time
    return True, 0

def update_cooldown(username, game_type):
    cooldowns = load_cooldowns()
    if username not in cooldowns:
        cooldowns[username] = {}
    cooldowns[username][game_type] = time.time()
    save_cooldowns(cooldowns)

def load_questions():
    try:
        if os.path.exists(QUESTIONS_FILE):
            with open(QUESTIONS_FILE, "r", encoding="utf-8") as f:
                questions = [q.strip() for q in f.readlines() if q.strip()]
            return questions
    except Exception as e:
        print(f"خطأ في تحميل الأسئلة: {e}")
    return []

def get_random_question():
    questions = load_questions()
    if questions:
        return random.choice(questions)
    return "لا توجد أسئلة متاحة حالياً، الرجاء إضافة المزيد من الأسئلة."

def cleanup_expired_tweets():
    tweets = load_tweets_data()
    now = datetime.now()
    valid_tweets = [
        tweet for tweet in tweets 
        if datetime.fromisoformat(tweet['timestamp']) > now - timedelta(hours=TWEET_EXPIRY_HOURS)
    ]
    
    if len(valid_tweets) < len(tweets):
        save_tweets_data(valid_tweets)
        print(f"تم تنظيف {len(tweets) - len(valid_tweets)} تغريدة منتهية الصلاحية")

def add_tweet(username, room, tweet_text):
    tweets = load_tweets_data()
    tweets.append({
        'username': username,
        'room': room,
        'text': tweet_text,
        'timestamp': datetime.now().isoformat()
    })
    save_tweets_data(tweets)
    cleanup_expired_tweets()

def calculate_yield(base_yield, user_data):
    """حساب العائد مع المكافآت والمستويات"""
    try:
        bonus = 1.0
        user_level = user_data.get('level', 1)
        
        # مكافأة عدد الأراضي
        lands_count = len(user_data.get('lands', []))
        for threshold, multiplier in INVESTMENT_FEATURES["bonus_levels"].items():
            if lands_count >= threshold:
                bonus = multiplier
        return int(base_yield * bonus * user_level)
    except Exception as e:
        print(f"Error in calculate_yield: {e}")
        return base_yield

# إعدادات الترحيب المخصصة لكل غرفة
WELCOME_MESSAGES = {}  # {room: {bot_username: welcome_message}}

def save_welcome_messages():
    """حفظ رسائل الترحيب المخصصة"""
    try:
        with open(WELCOME_FILE, 'w', encoding='utf-8') as f:
            json.dump(WELCOME_MESSAGES, f, ensure_ascii=False, indent=2)
        print(f"✅ تم حفظ {len(WELCOME_MESSAGES)} رسائل ترحيب")
    except Exception as e:
        print(f"❌ خطأ في حفظ رسائل الترحيب: {e}")

def load_welcome_messages():
    """تحميل رسائل الترحيب المخصصة"""
    global WELCOME_MESSAGES
    try:
        if os.path.exists(WELCOME_FILE):
            with open(WELCOME_FILE, 'r', encoding='utf-8') as f:
                WELCOME_MESSAGES = json.load(f)
            print(f"✅ تم تحميل {len(WELCOME_MESSAGES)} رسائل ترحيب")
            return True
    except Exception as e:
        print(f"❌ خطأ في تحميل رسائل الترحيب: {e}")
    return False

async def wc_user_joined(ws, data, bot_username):
    """دالة الترحيب بالمستخدمين الجدد مع الرسائل المخصصة"""
    try:
        room = data.get('name', '')
        frm = data.get('username', '')
        
        # تجاهل إذا كان البوت نفسه
        if frm == bot_username:
            return
        
        # الحصول على معلومات البوت
        bot_info = SUB_BOTS.get(bot_username, {})
        if not bot_info:
            return
        
        room_info = bot_info.get('rooms', {}).get(room, {})
        if not room_info:
            return
        
        # التحقق من إعدادات الترحيب - الافتراضي مفعل
        welcome_enabled = room_info.get('welcome_settings', {}).get('enabled', True)
        
      #  print(f"🔔 [{bot_username}] دخول {frm} إلى {room} - الترحيب: {'مفعل' if welcome_enabled else 'معطل'}")
        
        if not welcome_enabled:
      #      print(f"⏸️ [{bot_username}] الترحيب معطل للغرفة {room}")
            return
        
        # التحقق من وجود رسالة ترحيب مخصصة لهذه الغرفة والبوته
        custom_welcome = None
        if room in WELCOME_MESSAGES and bot_username in WELCOME_MESSAGES[room]:
            custom_welcome = WELCOME_MESSAGES[room][bot_username]
            #      print(f"📝 [{bot_username}] وجد رسالة ترحيب مخصصة: {custom_welcome}")
        #     else:
        #        print(f"📝 [{bot_username}] لا توجد رسالة ترحيب مخصصة، سيتم استخدام الرسالة الافتراضية")
        
        if custom_welcome:
            # استبدال المعرفات في رسالة الترحيب المخصصة
            welcome_msg = custom_welcome.replace("%u", f"{frm}")
            try:
                await send_group_msg(ws, room, welcome_msg)
                #      print(f"👋 [{bot_username}] تم ترحيب {frm} في {room} برسالة مخصصة")
            except Exception as e:
                print(f"❌ [{bot_username}] خطأ في إرسال رسالة الترحيب: {str(e)}")
        else:
            # استخدام رسائل الترحيب الافتراضية
            welcome_messages = [
                f"""
🎊━━━━━━━━━━━━━━━━━━━━🎊
👋 مرحباً بك @{frm}
🏠 في غرفة {room}
🎊━━━━━━━━━━━━━━━━━━━━🎊
""",
                f"""
    🌟━━━━━━━━━━━━━━━━━━━━🌟
🎉 أهلاً وسهلاً @{frm}
✨ في غرفة {room}
🌟━━━━━━━━━━━━━━━━━━━━🌟
""",
                f"""
🎀━━━━━━━━━━━━━━━━━━━━🎀
💖 أهلًا بك يا @{frm}
🏡 إلى غرفة {room}
😊 نتمنى لك أوقاتاً سعيدة
🎀━━━━━━━━━━━━━━━━━━━━🎀
                    """
            ]
            
            welcome_msg = random.choice(welcome_messages)
            try:
                await send_group_msg(ws, room, welcome_msg)
                #         print(f"👋 [{bot_username}] تم ترحيب {frm} في {room} برسالة افتراضية")
            except Exception as e:
                print(f"❌ [{bot_username}] خطأ في إرسال رسالة الترحيب: {str(e)}")
            
    except Exception as e:
        print(f"❌ [{bot_username}] خطأ في الترحيب: {str(e)}")
async def handle_welcome_setting(ws, data, bot_username):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')

    
    # التحقق من صلاحيات المستخدم باستخدام النظام الجديد
    if not await is_room_master(frm, bot_username, room):
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        return
    

    print(f"🔧 [{bot_username}] معالجة أمر الترحيب: {msg} من {frm} في {room}")
    
    # الحصول على معلومات البوت والغرفة
    bot_info = SUB_BOTS.get(bot_username, {})
    if not bot_info:
        print(f"❌ [{bot_username}] معلومات البوت غير موجودة")
        return
    
    room_info = bot_info.get('rooms', {}).get(room, {})
    if not room_info:
        print(f"❌ [{bot_username}] معلومات الغرفة {room} غير موجودة")
        return
    
    # الحصول على الماستر والمستيرين الإضافيين
    master_user = room_info.get('master')
    additional_masters = room_info.get('additional_masters', [])
    
    print(f"🔑 [{bot_username}] الماستر الرئيسي: {master_user}")
    print(f"👥 [{bot_username}] الماسترين الإضافيين: {additional_masters}")
    print(f"👤 [{bot_username}] المستخدم الطالب: {frm}")
    
    # التحقق من صلاحيات المستخدم
    is_master = (frm == master_user) or (frm in additional_masters)
    
    if not is_master:
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        return
    
    print(f"✅ [{bot_username}] {frm} لديه صلاحيات الماستر")

    # تفعيل/تعطيل الترحيب بـ wc!on و wc!off
    if msg == "wc!on":
        print(f"🟢 [{bot_username}] تفعيل الترحيب بواسطة {frm}")
        if 'welcome_settings' not in SUB_BOTS[bot_username]['rooms'][room]:
            SUB_BOTS[bot_username]['rooms'][room]['welcome_settings'] = {}
        SUB_BOTS[bot_username]['rooms'][room]['welcome_settings']['enabled'] = True
        save_bots_data()
        await send_group_msg(ws, room, "✅ تم تفعيل الترحيب في هذه الغرفة")
        print(f"✅ [{bot_username}] تم تفعيل الترحيب في غرفة {room} بواسطة {frm}")
        return
    
    elif msg == "wc!off":
        print(f"🔴 [{bot_username}] إيقاف الترحيب بواسطة {frm}")
        if 'welcome_settings' not in SUB_BOTS[bot_username]['rooms'][room]:
            SUB_BOTS[bot_username]['rooms'][room]['welcome_settings'] = {}
        SUB_BOTS[bot_username]['rooms'][room]['welcome_settings']['enabled'] = False
        save_bots_data()
        await send_group_msg(ws, room, "❌ تم إيقاف الترحيب في هذه الغرفة")
        print(f"❌ [{bot_username}] تم إيقاف الترحيب في غرفة {room} بواسطة {frm}")
        return

    # تعيين رسالة ترحيب مخصصة بـ +wc@
    elif msg.startswith("+wc@"):
        try:
            welcome_message = msg.split("@", 1)[1].strip()
            print(f"✏️ [{bot_username}] محاولة تعيين رسالة ترحيب: {welcome_message}")
            
            # التحقق من وجود معرفات صحيحة
            if "%u" not in welcome_message:
                await send_group_msg(ws, room, "⚠️ يجب أن تحتوي رسالة الترحيب على %u (اسم المستخدم)")
                return
            
            # حفظ رسالة الترحيب المخصصة للغرفة
            if room not in WELCOME_MESSAGES:
                WELCOME_MESSAGES[room] = {}
            
            WELCOME_MESSAGES[room][bot_username] = welcome_message
            save_welcome_messages()  # حفظ الرسالة في الملف
            
            await send_group_msg(ws, room, f"✅ تم تعيين رسالة الترحيب للغرفة:\n{welcome_message}")
            print(f"✅ [{bot_username}] تم تعيين رسالة ترحيب في غرفة {room} بواسطة {frm}")
            
        except Exception as e:
            error_msg = f"⚠️ خطأ في تعيين رسالة الترحيب: {str(e)}"
            await send_group_msg(ws, room, error_msg)
            print(f"❌ [{bot_username}] {error_msg}")
    
    # عرض رسالة الترحيب الحالية بـ l@wc
    elif msg == "l@wc":
        print(f"📋 [{bot_username}] عرض رسالة الترحيب الحالية")
        if room in WELCOME_MESSAGES and bot_username in WELCOME_MESSAGES[room]:
            current_welcome = WELCOME_MESSAGES[room][bot_username]
            await send_group_msg(ws, room, f"📋 رسالة الترحيب الحالية:\n{current_welcome}")
            print(f"📋 [{bot_username}] رسالة الترحيب الحالية: {current_welcome}")
        else:
            await send_group_msg(ws, room, "⚠️ لم يتم تعيين رسالة ترحيب مخصصة لهذه الغرفة")
            print(f"⚠️ [{bot_username}] لا توجد رسالة ترحيب مخصصة للغرفة {room}")
    
    # حذف رسالة الترحيب بـ -wc
    elif msg == "-wc":
        print(f"🗑️ [{bot_username}] محاولة حذف رسالة الترحيب")
        if room in WELCOME_MESSAGES and bot_username in WELCOME_MESSAGES[room]:
            deleted_message = WELCOME_MESSAGES[room][bot_username]
            del WELCOME_MESSAGES[room][bot_username]
            save_welcome_messages()  # حفظ التغيير في الملف
            
            # إذا لم تعد هناك رسائل ترحيب للغرفة، حذف الغرفة من القاموس
            if not WELCOME_MESSAGES[room]:
                del WELCOME_MESSAGES[room]
                
            await send_group_msg(ws, room, f"✅ تم حذف رسالة الترحيب:\n{deleted_message}")
            print(f"🗑️ [{bot_username}] تم حذف رسالة ترحيب في غرفة {room} بواسطة {frm}")
        else:
            await send_group_msg(ws, room, "⚠️ لا توجد رسالة ترحيب مخصصة للحذف")
            print(f"⚠️ [{bot_username}] لا توجد رسالة ترحيب للحذف في الغرفة {room}")

async def restore_sub_bots():
    """
    تحميل بيانات البوتات فقط بدون تشغيلها
    """
    if not load_bots_data():
        return False

    load_custom_replies()
    load_welcome_messages()
    load_room_masters()

    print(f"📦 تم تحميل بيانات {len(SUB_BOTS)} بوت")
    return True

async def login(ws, username, password):
    jsonbody = {
        HANDLER: HANDLER_LOGIN,
        "id": gen_random_str(20),
        "username": username,
        "password": password
    }
    await ws.send(json.dumps(jsonbody, ensure_ascii=False))

async def join_group(ws, group):
    jsonbody = {
        HANDLER: HANDLER_ROOM_JOIN,
        "id": gen_random_str(20),
        "name": group
    }
    await ws.send(json.dumps(jsonbody, ensure_ascii=False))

import yt_dlp
import re
ydl_opts.update({
    'cachedir': False,
    'noprogress': True,
    'nooverwrites': True,
})


import logging

# إعداد logging للصوت
music_logger = logging.getLogger('music_system')
music_logger.setLevel(logging.DEBUG)

# ملف log للصوت
fh = logging.FileHandler('music_errors.log')
fh.setLevel(logging.ERROR)
formatter = logging.Formatter('%(asctime)s - %(name)s - %(levelname)s - %(message)s')
fh.setFormatter(formatter)
music_logger.addHandler(fh)


def scrape_music_from_yt(search_query):
    """
    دالة محسنة لاستخراج روابط الموسيقى من YouTube
    """
    try:
        ydl_opts = {
            'format': 'bestaudio[ext=m4a]/bestaudio/best',
            'quiet': True,
            'no_warnings': True,
            'default_search': 'ytsearch1:',
            'noplaylist': True,
            'extract_flat': True,
            'socket_timeout': 30,
            'source_address': '0.0.0.0',
            'force-ipv4': True,
            'cachedir': False,
            'nocheckcertificate': True,
            'ignoreerrors': True,
            'no_color': True,
            'skip_download': True,
            'force_generic_extractor': False,
            'postprocessors': [{
                'key': 'FFmpegExtractAudio',
                'preferredcodec': 'mp3',
                'preferredquality': '192',
            }]
        }

        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # تنظيف الاستعلام
            search_query = search_query.strip()
            print(f"🎵 بحث عن: {search_query}")
            
            # الحصول على المعلومات
            info = ydl.extract_info(f"ytsearch:{search_query}", download=False)
            
            if not info or 'entries' not in info or not info['entries']:
                print("❌ لم يتم العثور على نتائج")
                return None
            
            # أخذ أول نتيجة
            video = info['entries'][0]
            
            # التحقق من وجود الرابط
            if not video.get('url'):
                print("❌ لا يوجد رابط مباشر")
                return None
            
            # الحصول على أفضل تنسيق صوتي
            formats = video.get('formats', [])
            audio_url = None
            
            # البحث عن روابط الصوت المباشرة
            for fmt in formats:
                if fmt.get('acodec') != 'none' and fmt.get('vcodec') == 'none':
                    if fmt.get('url'):
                        audio_url = fmt['url']
                        break
            
            # إذا لم نجد رابط صوت، نستخدم رابط الفيديو
            if not audio_url:
                audio_url = video.get('url')
            
            if not audio_url:
                print("❌ لم يتم العثور على رابط للصوت")
                return None
            
            # إرجاع البيانات
            return {
                'url': audio_url,
                'title': video.get('title', search_query),
                'duration': video.get('duration', 0),
                'thumbnail': video.get('thumbnail'),
                'webpage_url': video.get('webpage_url', ''),
                'uploader': video.get('uploader', ''),
                'view_count': video.get('view_count', 0)
            }
            
    except Exception as e:
        print(f"❌ خطأ في الاستخراج: {str(e)}")
        print(f"تفاصيل الخطأ: {traceback.format_exc()}")
        return None


async def change_user_role(ws, room, target_user, new_role):
    """
    دالة أساسية لتغيير صلاحيات المستخدم
    """
    valid_roles = {
        'owner': (HANDLER_ROOM_ADMIN, TARGET_ROLE_OWNER),
        'admin': (HANDLER_ROOM_ADMIN, TARGET_ROLE_ADMIN),
        'member': (HANDLER_ROOM_ADMIN, TARGET_ROLE_MEMBER),
        'user': (HANDLER_ROOM_EVENT, TARGET_ROLE_USER),
        'kick': (HANDLER_ROOM_ADMIN, TARGET_ROLE_KICK),
        'ban': (HANDLER_ROOM_OUTCAST, TARGET_ROLE_BAN),
        'outcast': (HANDLER_ROOM_OUTCAST, TARGET_ROLE_OUTCAST)
    }
    
    if new_role not in valid_roles:
        raise ValueError(f"Invalid role: {new_role}")

    handler, role_value = valid_roles[new_role]
    
    json_body = {
        HANDLER: handler,
        ID: gen_random_str(20),
        TYPE: CHANGE_ROLE,
        "room": room,
        "username": target_user,
        "role": role_value
    }
    
    await ws.send(json.dumps(json_body))
    return True

# الدوال المساعدة لكل صلاحية
async def set_owner(ws, room, target_user, requester):
    """تعيين مستخدم كمؤسس للغرفة"""
    await change_user_role(ws, room, target_user, 'owner')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم تعيين @{target_user} كمؤسس للغرفة 👑")

async def set_admin(ws, room, target_user, requester):
    """ترقية مستخدم إلى أدمن"""
    await change_user_role(ws, room, target_user, 'admin')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم ترقية @{target_user} إلى مشرف 🛡️")

async def set_member(ws, room, target_user, requester):
    """تعيين مستخدم كعضو عادي"""
    await change_user_role(ws, room, target_user, 'member')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم تعيين @{target_user} كعضو عادي 👤")

async def set_user(ws, room, target_user, requester):
    """إزالة الصلاحيات (عضو زائر)"""
    await change_user_role(ws, room, target_user, 'user')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم إزالة صلاحيات @{target_user} 👋")

async def kick_user(ws, room, target_user, requester):
    """طرد مستخدم من الغرفة"""
    await change_user_role(ws, room, target_user, 'kick')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم طرد @{target_user} من الغرفة 🚪")

async def ban_user(ws, room, target_user, requester):
    """حظر مستخدم من الغرفة"""
    await change_user_role(ws, room, target_user, 'ban')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم حظر @{target_user} من الغرفة ⛔")

async def outcast_user(ws, room, target_user, requester):
    """حظر شامل للمستخدم"""
    await change_user_role(ws, room, target_user, 'outcast')
    await send_group_msg(ws, room, f"【 {requester} 】\nتم حظر @{target_user} بشكل نهائي 💢")



async def leave_group(ws, room):
    jsonbody = {
        HANDLER: HANDLER_ROOM_LEAVE,
        "name": room,
        "id": gen_random_str(20)
    }
    await ws.send(json.dumps(jsonbody))

async def send_group_msg(ws, room, msg):
    await asyncio.sleep(0.2)
    json_body = {
        HANDLER: HANDLER_ROOM_MESSAGE,
        "id": gen_random_str(20),
        "room": room,
        "type": MSG_TYPE_TXT,
        "url": "",
        "body": msg,
        "length": ""
    }
    await ws.send(json.dumps(json_body, ensure_ascii=False))


async def send_group_image(ws, room, image_url):
    """
    إرسال صورة إلى مجموعة
    :param ws: WebSocket connection
    :param room: معرف المجموعة
    :param image_url: رابط الصورة (URL)
    """
    await asyncio.sleep(0.2)
    json_body = {
        HANDLER: HANDLER_ROOM_MESSAGE,
        "id": gen_random_str(20),
        "room": room,
        "type": MSG_TYPE_IMG,  # نوع الرسالة صورة
        "url": image_url,      # رابط الصورة
        "body": "",           # فارغ لإرسال الصور
        "length": ""          # يمكن تركيه فارغاً أو إضافة حجم الصورة
    }
    await ws.send(json.dumps(json_body, ensure_ascii=False))


async def send_pvt_msg(ws, user, msg):
    jsonbody = {
        HANDLER: HANDLER_CHAT_MESSAGE,
        "id": gen_random_str(20),
        "to": user,
        "type": MSG_TYPE_TXT,
        "url": "",
        "body": msg,
        "length": ""
    }
    await ws.send(json.dumps(jsonbody))


async def send_group_audio(ws, room, audio_url, duration=""):
    """
    إرسال ملف صوتي إلى مجموعة (نسخة محسنة)
    """
    try:
        await asyncio.sleep(0.5)  # تأخير أطول
        
        # تنظيف المدة
        if duration:
            try:
                duration = str(duration).strip()
            except:
                duration = ""
        
        print(f"🎵 إرسال صوت إلى {room} | مدة: {duration}")
        print(f"🔗 الرابط: {audio_url[:80]}...")
        
        # إرسال رسالة صوتية
        json_body = {
            HANDLER: HANDLER_ROOM_MESSAGE,
            "id": gen_random_str(20),
            "room": room,
            "type": MSG_TYPE_AUDIO,
            "url": audio_url,
            "body": "",              # يمكن وضع وصف هنا إذا كان مدعوماً
            "length": duration
        }
        
        await ws.send(json.dumps(json_body, ensure_ascii=False))
        print(f"✅ تم إرسال طلب الصوت بنجاح")
        
    except Exception as e:
        print(f"❌ خطأ في إرسال الصوت: {str(e)}")
        raise e

async def send_pvt_audio(ws, user, audio_url, duration=""):
    """
    إرسال ملف صوتي إلى مستخدم بشكل خاص
    :param ws: WebSocket connection
    :param user: معرف المستخدم
    :param audio_url: رابط الملف الصوتي (URL)
    :param duration: مدة الصوت (اختياري)
    """
    await asyncio.sleep(0.2)
    json_body = {
        HANDLER: HANDLER_CHAT_MESSAGE,
        "id": gen_random_str(20),
        "to": user,
        "type": MSG_TYPE_AUDIO,  # نوع الرسالة صوت
        "url": audio_url,        # رابط الملف الصوتي
        "body": "",              # فارغ لإرسال الصوت
        "length": duration       # مدة الصوت
    }
    await ws.send(json.dumps(json_body, ensure_ascii=False))


async def handle_play_command(ws, data, bot_username, is_silent):
    """
    معالجة أمر تشغيل الموسيقى
    """
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من التبريد
    cooldown_key = f"{room}_{frm}"
    if cooldown_key in MUSIC_COOLDOWN:
        if time.time() - MUSIC_COOLDOWN[cooldown_key] < 5:  # 5 ثواني بين الطلبات
            return
    
    MUSIC_COOLDOWN[cooldown_key] = time.time()
    
    # أمر تشغيل الموسيقى
    if msg.startswith("تشغيل "):
        search_query = msg[6:].strip()
        
        if not search_query:
            await send_group_msg(ws, room, "🎵 يرجى كتابة اسم الأغنية بعد 'تشغيل'")
            return
        
        # إعلام المستخدم بالبحث
        await send_group_msg(ws, room, f"🔍 @{frm} جاري البحث عن '{search_query}'...")
        
        try:
            # البحث عن الموسيقى
            music_results = search_music_enhanced(search_query, max_results=1)
            
            if not music_results:
                await send_group_msg(ws, room, f"❌ @{frm} لم أجد نتائج لـ '{search_query}'")
                return
            
            # أخذ أول نتيجة
            music_info = music_results[0]
            
            # إرسال معلومات الأغنية
            duration = music_info.get('duration', 0)
            
            # التحقق من أن المدة رقمية
            try:
                duration = float(duration)
                duration_min = int(duration // 60)
                duration_sec = int(duration % 60)
                duration_str = f"{duration_min}:{duration_sec:02d}"
            except (ValueError, TypeError):
                duration_str = "0:00"
                duration_min = 0
                duration_sec = 0
            
            info_msg = f"""
🎵━━━━━━━━━━━━━━━━━━━━🎵
   **{music_info.get('title', 'بدون عنوان')[:60]}**
   
   🎤 **الفنان:** {music_info.get('channel', 'غير معروف')[:30]}
   ⏱️ **المدة:** {duration_str}
   👤 **مطلوبة بواسطة:** @{frm}
   🎧 **جاري التشغيل...**
🎵━━━━━━━━━━━━━━━━━━━━🎵
            """
            
            await send_group_msg(ws, room, info_msg)
            
            # تحضير رابط الصوت
            audio_url = music_info.get('url', '')
            if not audio_url:
                await send_group_msg(ws, room, f"❌ @{frm} لم أجد رابط تشغيل للأغنية")
                return
            
            print(f"🎵 [{bot_username}] جاري إرسال: {audio_url[:100]}...")
            
            # إرسال الأغنية باستخدام دالة send_group_audio
            await send_group_audio(
                ws, 
                room, 
                audio_url, 
                duration_str  # إرسال المدة كسلسلة نصية
            )
            
            # حفظ في السجل
            if room not in MUSIC_HISTORY:
                MUSIC_HISTORY[room] = []
            
            MUSIC_HISTORY[room].append({
                'title': music_info.get('title', 'بدون عنوان'),
                'requester': frm,
                'url': audio_url,
                'duration': duration_str,
                'time': datetime.now().isoformat()
            })
            
            # حفظ آخر 50 أغنية فقط
            if len(MUSIC_HISTORY[room]) > 50:
                MUSIC_HISTORY[room] = MUSIC_HISTORY[room][-50:]
            
            print(f"✅ [{bot_username}] تم تشغيل '{music_info.get('title', 'بدون عنوان')}' لـ @{frm} في {room}")
            
        except Exception as e:
            print(f"❌ [{bot_username}] خطأ في تشغيل الموسيقى: {str(e)}")
            print(f"تفاصيل الخطأ: {traceback.format_exc()}")
            await send_group_msg(ws, room, f"❌ @{frm} حدث خطأ في تشغيل الأغنية")
    
    # أمر سجل التشغيل
    elif msg == "سجل التشغيل" or msg == "آخر الأغاني":
        if room in MUSIC_HISTORY and MUSIC_HISTORY[room]:
            history_msg = "📜 **آخر 10 أغاني تم تشغيلها:**\n"
            history_msg += "━━━━━━━━━━━━━━━━━━━━\n"
            
            for i, item in enumerate(MUSIC_HISTORY[room][-10:], 1):
                try:
                    time_str = datetime.fromisoformat(item['time']).strftime("%H:%M")
                except:
                    time_str = "غير معروف"
                
                title = item.get('title', 'بدون عنوان')
                title = title[:40] + "..." if len(title) > 40 else title
                
                history_msg += f"{i}. **{title}**\n"
                history_msg += f"   👤 @{item.get('requester', 'مجهول')} | ⏰ {time_str}\n\n"
            
            await send_group_msg(ws, room, history_msg)
        else:
            await send_group_msg(ws, room, "📭 لا يوجد سجل تشغيل بعد")




# المتغيرات العامة
active_bots_count = 0
BOT_WS = {}  # قاموس لتتبع اتصالات البوتات
start_time = datetime.now()  # وقت بدء التشغيل
async def update_profile(ws, status=None):
    try:
        global active_bots_count
        
        active_bots_count = len(SUB_BOTS)
        
        if status is None:
            status = f"""<p style='background-color:white'><big><big><big><big><font color='black'>𝕥𝕩𝕓𝕠𝕥</font></big></big></big></big></p><br><small>Uptime : 6h 10m 10s | Type : Main Bot</small><p><small>Developer : <font color='red'>xmafia</font> | Admin : سـ♀∫♥∫♂°◦.حلــب.◦°♂∫♥∫♀ــيدة<font color='blue'>-</font></small></p><small>📈 Active : {active_bots_count} | 🧲 Active hangbots : 279</small><br><br>𝐒𝐞𝐧𝐝 𝐇𝐞𝐥𝐩 𝐓𝐨 𝐆𝐞𝐭 𝐒𝐭𝐚𝐫𝐭𝐞𝐝<br><br>⚡ Manage Gifts, Music, Games & more with txbot https://txbot.ct.ws
            """
            
        if len(status) > 500:
            status = status[:500] + "..."
            
        profile_data = {
            "handler": HANDLER_PROFILE_UPDATE,
            "id": gen_random_str(20),
            "type": "status",
            "value": status,
            "timestamp": int(time.time())
        }
        await ws.send(json.dumps(profile_data, ensure_ascii=False))
        
        await notify_sub_bots(active_bots_count)
        
    except Exception as e:
        print(f"Profile update error: {str(e)}")

async def notify_sub_bots(count):
    """إرسال تحديث عدد البوتات النشطة للبوتات الفرعية"""
    for bot_username, ws in BOT_WS.items():
        try:
            await send_pvt_msg(ws, bot_username, f"📢 عدد البوتات النشطة الآن: {count}")
        except Exception as e:
            print(f"خطأ في إرسال التحديث للبوت {bot_username}: {str(e)}")

async def send_random_tweet(ws, room):
    tweets = load_tweets_data()
    if not tweets:
        await send_group_msg(ws, room, "لا توجد تغريدات متاحة حالياً")
        return
    
    tweet = random.choice(tweets)
    tweet_time = datetime.fromisoformat(tweet['timestamp']).strftime("%H:%M")
    await send_group_msg(ws, room, f"📬  @{tweet['username']} 💬 {tweet['room']}\n✒️ : {tweet['text']}\n⏰ : {tweet_time}")

async def change_role(ws, room, target, role, requester):
    jsonbody = {
        HANDLER: HANDLER_ROOM_EVENT,
        "id": gen_random_str(20),
        "room": room,
        "type": "role",
        "username": target,
        "role": role
    }
    await ws.send(json.dumps(jsonbody))
    
    role_names = {
        TARGET_ROLE_OWNER: "أونر",
        TARGET_ROLE_ADMIN: "أدمن",
        TARGET_ROLE_MEMBER: "عضو",
        TARGET_ROLE_OUTCAST: "محظور",
        TARGET_ROLE_KICK: "مطرود"
    }
    
    await send_group_msg(ws, room, f"تم تغيير صلاحية {target} إلى {role_names.get(role, role)} بواسطة {requester}")

async def add_master(ws, bot_username, room, requester, new_master):
    if bot_username not in SUB_BOTS:
        return
    
    room_info = SUB_BOTS[bot_username]['rooms'].get(room, {})
    master_user = room_info.get('master')
    
    if requester != master_user:
        await send_group_msg(ws, room, "⚠️ فقط الماستر الرئيسي يمكنه إضافة مدراء جدد")
        return
    
    if 'additional_masters' not in SUB_BOTS[bot_username]['rooms'][room]:
        SUB_BOTS[bot_username]['rooms'][room]['additional_masters'] = []
    
    if new_master not in SUB_BOTS[bot_username]['rooms'][room]['additional_masters']:
        SUB_BOTS[bot_username]['rooms'][room]['additional_masters'] = [new_master]
        save_bots_data()
        await send_group_msg(ws, room, f"تم منح {new_master} صلاحيات التحكم بالبوت")
    else:
        await send_group_msg(ws, room, f"المستخدم {new_master} لديه بالفعل صلاحيات التحكم")

async def remove_master(ws, bot_username, room, requester, target_master):
    if bot_username not in SUB_BOTS:
        return
    
    room_info = SUB_BOTS[bot_username]['rooms'].get(room, {})
    master_user = room_info.get('master')
    
    if requester != master_user:
        await send_group_msg(ws, room, "⚠️ فقط الماستر الرئيسي يمكنه إزالة مدراء")
        return
    
    if 'additional_masters' not in SUB_BOTS[bot_username]['rooms'][room]:
        await send_group_msg(ws, room, f"⚠️ لا يوجد مدراء إضافيين في هذه الغرفة")
        return
    
    if target_master not in SUB_BOTS[bot_username]['rooms'][room]['additional_masters']:
        await send_group_msg(ws, room, f"⚠️ المستخدم {target_master} ليس لديه صلاحيات التحكم")
    else:
        SUB_BOTS[bot_username]['rooms'][room]['additional_masters'].remove(target_master)
        save_bots_data()
        await send_group_msg(ws, room, f"تم إزالة صلاحيات التحكم من {target_master}")



async def handle_race_commands(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
  
    
    if msg == "سباق":
        # البحث عن سباق ينتظر منافساً في أي غرفة
        waiting_race = None
        for race_id, race in ACTIVE_RACES.items():
            if not race.is_ready() and race.player1 != frm:
                waiting_race = race
                break
        
        if waiting_race:
            # انضمام إلى سباق موجود
            horse_name = random.choice(HORSE_NAMES)
            waiting_race.add_opponent(room, bot_username, frm)
            
            # إرسال إشعار للمتسابقين
            same_room = room == waiting_race.room1
            
            if same_room:
                # نفس الغرفة - رسالة واحدة
                msg = f"""
👤 {frm} و {waiting_race.player1} في السباق!
حصان {frm}: {horse_name} 🐎
حصان {waiting_race.player1}: {waiting_race.horse_name1} 🐎
السباق سيبدأ الآن!
                """
                await send_group_msg(ws, room, msg)
            else:
                # غرف مختلفة - رسالتين منفصلتين
                msg1 = f"👤 {frm} انضم للسباق من الغرفة الأخرى!\nحصانك: {waiting_race.horse_name1} 🐎\nالسباق سيبدأ الآن!"
                msg2 = f"👤 {waiting_race.player1} انضم للسباق من الغرفة الأخرى!\nحصانك: {horse_name} 🐎\nالسباق سيبدأ الآن!"
                
                ws1 = get_ws_for_bot(waiting_race.bot1)
                if ws1:
                    await send_group_msg(ws1, waiting_race.room1, msg1)
                
                await send_group_msg(ws, room, msg2)
            
            await asyncio.sleep(2)
            await start_race(waiting_race)
        else:
            # إنشاء سباق جديد
            horse_name = random.choice(HORSE_NAMES)
            new_race = Race(room, bot_username, frm)
            new_race.horse_name1 = horse_name  # حفظ اسم الحصان الأول
            ACTIVE_RACES[new_race.id] = new_race
            
            await send_group_msg(ws, room, f"""
👤: {frm}
🧍‍♂️: 1/2
حصانك: {horse_name} 🐎
بإنتظار منافس...
            """)
            
            asyncio.create_task(expire_race_if_not_joined(new_race.id))
            
        
    elif msg == "نقاطي":
        stats = get_user_stats(frm)
        if not stats:
            await send_group_msg(ws, room, f"@{frm} ليس لديك نقاط مسجلة بعد!")
            return
        
        response = f"""
📊 إحصائيات @{frm}:
- النقاط الحالية: {stats.get('points', 0)}
        """
        
        if 'games' in stats:
            games_stats = []
            for game, data in stats['games'].items():
                games_stats.append(f"{game}: {data['wins']} فوز - {data['losses']} خسارة - إجمالي النقاط: {data['total_points']}")
            
            response += "\n\n🎮 الألعاب:\n" + "\n".join(games_stats)
        
        await send_group_msg(ws, room, response)

async def end_race_if_not_completed(ws, race_id):
    await asyncio.sleep(60)
    
    if race_id in ACTIVE_RACES:
        race = ACTIVE_RACES[race_id]
        if len(race['participants']) == 1:
            await send_group_msg(ws, race['room'], f"⏱️ انتهى الوقت ولم يكتمل السباق! {race['participants'][0]['username']} لم يجد منافساً")
            del ACTIVE_RACES[race_id]



async def expire_race_if_not_joined(race_id):
    await asyncio.sleep(60)  # انتظار 60 ثانية
    
    if race_id in ACTIVE_RACES and not ACTIVE_RACES[race_id].is_ready():
        race = ACTIVE_RACES[race_id]
        ws = get_ws_for_bot(race.bot1)
        if ws:
            await send_group_msg(ws, race.room1, "⏱️ انتهى الوقت ولم يجد السباق منافساً!")
        del ACTIVE_RACES[race_id]

async def start_race(race):
    if not race.is_ready():
        return
    
    race.started = True
    
    # تحديد ما إذا كان المتسابقين في نفس الغرفة
    same_room = race.room1 == race.room2
    
    # إرسال رسالة البداية
    start_msg = "🏁🏁🏁 بدأ السباق! 🏁🏁🏁"
    
    if same_room:
        # إذا كانوا في نفس الغرفة، نرسل الرسالة مرة واحدة فقط
        ws = get_ws_for_bot(race.bot1)
        if ws:
            await send_group_msg(ws, race.room1, start_msg)
    else:
        # إذا كانوا في غرف مختلفة، نرسل لكل غرفة
        ws1 = get_ws_for_bot(race.bot1)
        if ws1:
            await send_group_msg(ws1, race.room1, start_msg)
        
        ws2 = get_ws_for_bot(race.bot2)
        if ws2:
            await send_group_msg(ws2, race.room2, start_msg)
    
    await asyncio.sleep(1)
    
    # إرسال رسالة السباق
    race_msg = "🐎🐎 المتسابقان يتسابقان بسرعة! 🐎🐎"
    
    if same_room:
        ws = get_ws_for_bot(race.bot1)
        if ws:
            await send_group_msg(ws, race.room1, race_msg)
    else:
        if ws1:
            await send_group_msg(ws1, race.room1, race_msg)
        if ws2:
            await send_group_msg(ws2, race.room2, race_msg)
    
    await asyncio.sleep(2)
    
    # تحديد الفائز عشوائياً
    winner = random.choice([race.player1, race.player2])
    loser = race.player2 if winner == race.player1 else race.player1
    
    # تحديث النقاط
    winner_points = update_user_points(winner, GAME_POINTS['race']['win'], "race")
    loser_points = update_user_points(loser, GAME_POINTS['race']['lose'], "race")
    
    # رسالة النتيجة
    result_message = f"""
🏆 **الفائز:**
{winner} 🎉
+{GAME_POINTS['race']['win']} نقطة (المجموع: {winner_points}) 💰
🧎‍♂️ **الخاسر:**
{loser} 😢
-{abs(GAME_POINTS['race']['lose'])} نقطة (المجموع: {loser_points}) 💸
    """
    
    # إرسال النتيجة
    if same_room:
        ws = get_ws_for_bot(race.bot1)
        if ws:
            await send_group_msg(ws, race.room1, result_message)
    else:
        if ws1:
            await send_group_msg(ws1, race.room1, result_message)
        if ws2:
            await send_group_msg(ws2, race.room2, result_message)
    
    # حذف السباق من القائمة النشطة
    del ACTIVE_RACES[race.id]

async def handle_room_challenge(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "لعبه":
        challenge_id = f"{room}_{frm}_{int(time.time())}"
        ROOM_CHALLENGES[challenge_id] = {
            'challenger': frm,
            'challenger_room': room,
            'challenger_bot': bot_username,
            'status': 'waiting',
            'created_at': time.time(),
            'game_type': None,
            'winner': None
        }
        
        await send_group_msg(ws, room, f"""
🎮 تحد جديد بين الغرف 🎮
تم إنشاء التحدي بواسطة @{frm}
بإنتظار لاعب من غرفة أخرى للانضمام
استخدم الأمر 'قبول @اسم_اللاعب' للانضمام
        """)
        
        asyncio.create_task(expire_challenge_if_not_accepted(challenge_id))
        
    elif msg.startswith("قبول @"):
        target_user = msg.split('@')[1].strip()
        
        active_challenge = None
        for challenge_id, challenge in ROOM_CHALLENGES.items():
            if challenge['status'] == 'waiting' and challenge['challenger'] == target_user:
                active_challenge = challenge
                break
        
        if active_challenge:
            active_challenge['opponent'] = frm
            active_challenge['opponent_room'] = room
            active_challenge['opponent_bot'] = bot_username
            active_challenge['status'] = 'accepted'
            
            challenger_msg = f"""
🎮 تم قبول التحدي 🎮
اللاعب: @{frm} من غرفة {room}
سيتم اختيار اللعبة عشوائياً...
            """
            
            opponent_msg = f"""
🎮 تم قبول التحدي 🎮
أنت تتحدى @{active_challenge['challenger']} من غرفة {active_challenge['challenger_room']}
سيتم اختيار اللعبة عشوائياً...
            """
            
            challenger_ws = get_ws_for_bot(active_challenge['challenger_bot'])
            opponent_ws = get_ws_for_bot(bot_username)
            
            if challenger_ws:
                await send_group_msg(challenger_ws, active_challenge['challenger_room'], challenger_msg)
            if opponent_ws:
                await send_group_msg(opponent_ws, room, opponent_msg)
            
            games = ["حجر ورقة مقص", "أسئلة ثقافية", "تخمين الرقم", "لعبة الكلمات", "مسابقة رياضيات"]
            selected_game = random.choice(games)
            active_challenge['game_type'] = selected_game
            
            await start_challenge_game(active_challenge, challenge_id)
        else:
            await send_group_msg(ws, room, f"⚠️ لا يوجد تحدٍ متاح من @{target_user}")

async def expire_challenge_if_not_accepted(challenge_id):
    await asyncio.sleep(CHALLENGE_TIMEOUT)
    
    if challenge_id in ROOM_CHALLENGES and ROOM_CHALLENGES[challenge_id]['status'] == 'waiting':
        challenge = ROOM_CHALLENGES[challenge_id]
        ws = get_ws_for_bot(challenge['challenger_bot'])
        if ws:
            await send_group_msg(ws, challenge['challenger_room'], "⏱️ انتهى الوقت ولم يقبل أحد التحدي")
        del ROOM_CHALLENGES[challenge_id]

async def start_challenge_game(challenge, challenge_id):
    game_type = challenge['game_type']
    
    challenger_ws = get_ws_for_bot(challenge['challenger_bot'])
    opponent_ws = get_ws_for_bot(challenge['opponent_bot'])
    
    if game_type == "حجر ورقة مقص":
        if challenger_ws:
            await send_group_msg(challenger_ws, challenge['challenger_room'], """
🎮 حجر ورقة مقص 🎮
اختر أحد الخيارات:
1. حجر 👊
2. ورقة ✋
3. مقص ✌️
أرسل اختيارك خلال 30 ثانية
            """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, challenge['opponent_room'], """
🎮 حجر ورقة مقص 🎮
اختر أحد الخيارات:
1. حجر 👊
2. ورقة ✋
3. مقص ✌️
أرسل اختيارك خلال 30 ثانية
            """)
        
        challenge['challenger_choice'] = None
        challenge['opponent_choice'] = None
        challenge['status'] = 'playing'
        
        asyncio.create_task(finish_rock_paper_scissors(challenge, challenge_id))
    
    elif game_type == "أسئلة ثقافية":
        questions = [
            {"question": "ما هي عاصمة فرنسا؟", "answer": "باريس"},
            {"question": "كم عدد أيام السنة الكبيسة؟", "answer": "366"},
            {"question": "ما هو أطول نهر في العالم؟", "answer": "النيل"}
        ]
        
        selected_question = random.choice(questions)
        challenge['current_question'] = selected_question
        challenge['status'] = 'playing'
        
        if challenger_ws:
            await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 أسئلة ثقافية 🎮
السؤال: {selected_question['question']}
أرسل إجابتك خلال 30 ثانية
            """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 أسئلة ثقافية 🎮
السؤال: {selected_question['question']}
أرسل إجابتك خلال 30 ثانية
            """)
        
        asyncio.create_task(finish_trivia_question(challenge, challenge_id))
    
    elif game_type == "تخمين الرقم":
        target_number = random.randint(1, 100)
        challenge['target_number'] = target_number
        challenge['status'] = 'playing'
        
        if challenger_ws:
            await send_group_msg(challenger_ws, challenge['challenger_room'], """
🎮 تخمين الرقم 🎮
سيتم اختيار رقم بين 1 و 100
حاول تخمين الرقم بأقل عدد من المحاولات
أرسل تخمينك (رقم فقط)
            """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, challenge['opponent_room'], """
🎮 تخمين الرقم 🎮
سيتم اختيار رقم بين 1 و 100
حاول تخمين الرقم بأقل عدد من المحاولات
أرسل تخمينك (رقم فقط)
            """)
        
        if challenger_ws:
            await send_pvt_msg(challenger_ws, challenge['challenger'], f"الرقم السري: {target_number}")
        if opponent_ws:
            await send_pvt_msg(opponent_ws, challenge['opponent'], f"الرقم السري: {target_number}")
    
    elif game_type == "لعبة الكلمات":
        words = ["كمبيوتر", "هاتف", "سيارة", "طائرة", "كتاب", "قلم", "شمس", "قمر"]
        target_word = random.choice(words)
        scrambled_word = ''.join(random.sample(target_word, len(target_word)))
        
        challenge['target_word'] = target_word
        challenge['scrambled_word'] = scrambled_word
        challenge['status'] = 'playing'
        
        if challenger_ws:
            await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 لعبة الكلمات 🎮
أعد ترتيب الأحرف لتكوين كلمة صحيحة:
{scrambled_word}
أرسل إجابتك خلال 30 ثانية
            """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 لعبة الكلمات 🎮
أعد ترتيب الأحتر لتكوين كلمة صحيحة:
{scrambled_word}
أرسل إجابتك خلال 30 ثانية
            """)
        
        asyncio.create_task(finish_word_game(challenge, challenge_id))
    
    elif game_type == "مسابقة رياضيات":
        operations = ['+', '-', '*']
        num1 = random.randint(1, 20)
        num2 = random.randint(1, 20)
        operation = random.choice(operations)
        
        if operation == '+':
            answer = num1 + num2
        elif operation == '-':
            answer = num1 - num2
        else:
            answer = num1 * num2
        
        challenge['math_question'] = f"{num1} {operation} {num2}"
        challenge['math_answer'] = answer
        challenge['status'] = 'playing'
        
        if challenger_ws:
            await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 مسابقة رياضيات 🎮
حل المسألة التالية:
{challenge['math_question']} = ?
أرسل إجابتك خلال 30 ثانية
            """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 مسابقة رياضيات 🎮
حل المسألة التالية:
{challenge['math_question']} = ?
أرسل إجابتك خلال 30 ثانية
            """)
        
        asyncio.create_task(finish_math_quiz(challenge, challenge_id))

async def process_challenge_answers(ws, data, bot_username):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    active_challenge = None
    challenge_id = None
    
    for c_id, challenge in ROOM_CHALLENGES.items():
        if challenge['status'] == 'playing' and (
            (challenge['challenger'] == frm and challenge['challenger_room'] == room) or
            (challenge['opponent'] == frm and challenge['opponent_room'] == room)
        ):
            active_challenge = challenge
            challenge_id = c_id
            break
    
    if not active_challenge:
        return
    
    game_type = active_challenge['game_type']
    
    if game_type == "حجر ورقة مقص":
        if msg in ["حجر", "ورقة", "مقص"]:
            if frm == active_challenge['challenger']:
                active_challenge['challenger_choice'] = msg
            else:
                active_challenge['opponent_choice'] = msg
            
            await send_group_msg(ws, room, f"تم تسجيل اختيارك: {msg}")
            
            if active_challenge.get('challenger_choice') and active_challenge.get('opponent_choice'):
                await finish_rock_paper_scissors(active_challenge, challenge_id)
    
    elif game_type == "أسئلة ثقافية":
        if frm == active_challenge['challenger']:
            active_challenge['challenger_answer'] = msg
            active_challenge['challenger_answer_time'] = time.time()
        else:
            active_challenge['opponent_answer'] = msg
            active_challenge['opponent_answer_time'] = time.time()
        
        await send_group_msg(ws, room, f"تم تسجيل إجابتك: {msg}")
        
        if active_challenge.get('challenger_answer') is not None and active_challenge.get('opponent_answer') is not None:
            await finish_trivia_question(active_challenge, challenge_id)
    
    elif game_type == "تخمين الرقم":
        if msg.isdigit():
            guess = int(msg)
            target = active_challenge['target_number']
            
            if guess == target:
                active_challenge['winner'] = frm
                
                await send_group_msg(ws, room, f"🎉 تهانينا! لقد خمنت الرقم الصحيح: {target}")
                
                other_player = active_challenge['opponent'] if frm == active_challenge['challenger'] else active_challenge['challenger']
                other_room = active_challenge['opponent_room'] if frm == active_challenge['challenger'] else active_challenge['challenger_room']
                other_bot = active_challenge['opponent_bot'] if frm == active_challenge['challenger'] else active_challenge['challenger_bot']
                
                other_ws = get_ws_for_bot(other_bot)
                if other_ws:
                    await send_group_msg(other_ws, other_room, f"❌ خسر @{other_player}! الرقم الصحيح كان: {target}")
                
                update_user_points(frm, GUESS_NUMBER_REWARD, "guess_number")
                await send_group_msg(ws, room, f"🎉 @{frm} حصل على {GUESS_NUMBER_REWARD} نقطة!")
                
                del ROOM_CHALLENGES[challenge_id]
            else:
                hint = "أعلى" if guess < target else "أقل"
                await send_group_msg(ws, room, f"❌ {guess} ليس الرقم الصحيح. الرقم الصحيح {hint} من هذا الرقم")
        else:
            await send_group_msg(ws, room, "⚠️ يرجى إدخال رقم فقط")
    
    elif game_type == "لعبة الكلمات":
        if frm == active_challenge['challenger']:
            active_challenge['challenger_answer'] = msg
            active_challenge['challenger_answer_time'] = time.time()
        else:
            active_challenge['opponent_answer'] = msg
            active_challenge['opponent_answer_time'] = time.time()
        
        await send_group_msg(ws, room, f"تم تسجيل إجابتك: {msg}")
        
        if active_challenge.get('challenger_answer') is not None and active_challenge.get('opponent_answer') is not None:
            await finish_word_game(active_challenge, challenge_id)
    
    elif game_type == "مسابقة رياضيات":
        if frm == active_challenge['challenger']:
            active_challenge['challenger_answer'] = msg
            active_challenge['challenger_answer_time'] = time.time()
        else:
            active_challenge['opponent_answer'] = msg
            active_challenge['opponent_answer_time'] = time.time()
        
        await send_group_msg(ws, room, f"تم تسجيل إجابتك: {msg}")
        
        if active_challenge.get('challenger_answer') is not None and active_challenge.get('opponent_answer') is not None:
            await finish_math_quiz(active_challenge, challenge_id)

async def finish_rock_paper_scissors(challenge, challenge_id):
    choices = {
        'حجر': 0,
        'ورقة': 1,
        'مقص': 2
    }
    
    challenger_choice = choices[challenge['challenger_choice']]
    opponent_choice = choices[challenge['opponent_choice']]
    
    result = (challenger_choice - opponent_choice) % 3
    
    if result == 0:
        winner = None  # تعادل
    elif result == 1:
        winner = challenge['challenger']
    else:
        winner = challenge['opponent']
    
    challenger_ws = get_ws_for_bot(challenge['challenger_bot'])
    opponent_ws = get_ws_for_bot(challenge['opponent_bot'])
    
    if winner:
        update_user_points(winner, 100, "rock_paper_scissors")
        result_msg = f"الفائز: @{winner} 🎉 (+100 نقطة)"
    else:
        result_msg = "تعادل بين اللاعبين!"
    
    if challenger_ws:
        await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 نتائج لعبة الحجر ورقة المقص:
@{challenge['challenger']}: {challenge['challenger_choice']}
@{challenge['opponent']}: {challenge['opponent_choice']}
{result_msg}
        """)
    
    if opponent_ws:
        await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 نتائج لعبة الحجر ورقة المقص:
@{challenge['challenger']}: {challenge['challenger_choice']}
@{challenge['opponent']}: {challenge['opponent_choice']}
{result_msg}
        """)
    
    del ROOM_CHALLENGES[challenge_id]

async def finish_trivia_question(challenge, challenge_id):
    correct_answer = challenge['current_question']['answer']
    challenger_correct = challenge['challenger_answer'].lower() == correct_answer.lower()
    opponent_correct = challenge['opponent_answer'].lower() == correct_answer.lower()
    
    challenger_ws = get_ws_for_bot(challenge['challenger_bot'])
    opponent_ws = get_ws_for_bot(challenge['opponent_bot'])
    
    if challenger_correct and not opponent_correct:
        winner = challenge['challenger']
        update_user_points(winner, 100, "trivia")
        result_msg = f"الفائز: @{winner} 🎉 (+100 نقطة)"
    elif opponent_correct and not challenger_correct:
        winner = challenge['opponent']
        update_user_points(winner, 100, "trivia")
        result_msg = f"الفائز: @{winner} 🎉 (+100 نقطة)"
    elif challenger_correct and opponent_correct:
        # من أجاب أولاً؟
        if challenge['challenger_answer_time'] < challenge['opponent_answer_time']:
            winner = challenge['challenger']
            update_user_points(winner, 100, "trivia")
            result_msg = f"الفائز: @{winner} 🎉 (+100 نقطة) (أجاب أولاً)"
        else:
            winner = challenge['opponent']
            update_user_points(winner, 100, "trivia")
            result_msg = f"الفائز: @{winner} 🎉 (+100 نقطة) (أجاب أولاً)"
    else:
        winner = None
        result_msg = "لا أحد أجاب بشكل صحيح!"
    
    if challenger_ws:
        await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 نتائج السؤال الثقافي:
السؤال: {challenge['current_question']['question']}
الإجابة الصحيحة: {correct_answer}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    if opponent_ws:
        await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 نتائج السؤال الثقافي:
السؤال: {challenge['current_question']['question']}
الإجابة الصحيحة: {correct_answer}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    del ROOM_CHALLENGES[challenge_id]

async def finish_word_game(challenge, challenge_id):
    correct_word = challenge['target_word']
    challenger_correct = challenge['challenger_answer'].lower() == correct_word.lower()
    opponent_correct = challenge['opponent_answer'].lower() == correct_word.lower()
    
    challenger_ws = get_ws_for_bot(challenge['challenger_bot'])
    opponent_ws = get_ws_for_bot(challenge['opponent_bot'])
    
    if challenger_correct and not opponent_correct:
        winner = challenge['challenger']
        update_user_points(winner, GAME_POINTS['word_game']['win'], "word_game")
        result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['word_game']['win']} نقطة)"
    elif opponent_correct and not challenger_correct:
        winner = challenge['opponent']
        update_user_points(winner, GAME_POINTS['word_game']['win'], "word_game")
        result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['word_game']['win']} نقطة)"
    elif challenger_correct and opponent_correct:
        # من أجاب أولاً؟
        if challenge['challenger_answer_time'] < challenge['opponent_answer_time']:
            winner = challenge['challenger']
            update_user_points(winner, GAME_POINTS['word_game']['win'], "word_game")
            result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['word_game']['win']} نقطة) (أجاب أولاً)"
        else:
            winner = challenge['opponent']
            update_user_points(winner, GAME_POINTS['word_game']['win'], "word_game")
            result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['word_game']['win']} نقطة) (أجاب أولاً)"
    else:
        winner = None
        result_msg = "لا أحد أجاب بشكل صحيح!"
    
    if challenger_ws:
        await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 نتائج لعبة الكلمات:
الكلمة الأصلية: {correct_word}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    if opponent_ws:
        await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 نتائج لعبة الكلمات:
الكلمة الأصلية: {correct_word}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    del ROOM_CHALLENGES[challenge_id]

async def finish_math_quiz(challenge, challenge_id):
    correct_answer = challenge['math_answer']
    challenger_correct = False
    opponent_correct = False
    
    try:
        challenger_correct = int(challenge['challenger_answer']) == correct_answer
    except:
        pass
    
    try:
        opponent_correct = int(challenge['opponent_answer']) == correct_answer
    except:
        pass
    
    challenger_ws = get_ws_for_bot(challenge['challenger_bot'])
    opponent_ws = get_ws_for_bot(challenge['opponent_bot'])
    
    if challenger_correct and not opponent_correct:
        winner = challenge['challenger']
        update_user_points(winner, GAME_POINTS['math_quiz']['win'], "math_quiz")
        result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['math_quiz']['win']} نقطة)"
    elif opponent_correct and not challenger_correct:
        winner = challenge['opponent']
        update_user_points(winner, GAME_POINTS['math_quiz']['win'], "math_quiz")
        result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['math_quiz']['win']} نقطة)"
    elif challenger_correct and opponent_correct:
        # من أجاب أولاً؟
        if challenge['challenger_answer_time'] < challenge['opponent_answer_time']:
            winner = challenge['challenger']
            update_user_points(winner, GAME_POINTS['math_quiz']['win'], "math_quiz")
            result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['math_quiz']['win']} نقطة) (أجاب أولاً)"
        else:
            winner = challenge['opponent']
            update_user_points(winner, GAME_POINTS['math_quiz']['win'], "math_quiz")
            result_msg = f"الفائز: @{winner} 🎉 (+{GAME_POINTS['math_quiz']['win']} نقطة) (أجاب أولاً)"
    else:
        winner = None
        result_msg = "لا أحد أجاب بشكل صحيح!"
    
    if challenger_ws:
        await send_group_msg(challenger_ws, challenge['challenger_room'], f"""
🎮 نتائج المسابقة الرياضية:
المسألة: {challenge['math_question']}
الإجابة الصحيحة: {correct_answer}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    if opponent_ws:
        await send_group_msg(opponent_ws, challenge['opponent_room'], f"""
🎮 نتائج المسابقة الرياضية:
المسألة: {challenge['math_question']}
الإجابة الصحيحة: {correct_answer}
@{challenge['challenger']}: {challenge['challenger_answer']}
@{challenge['opponent']}: {challenge['opponent_answer']}
{result_msg}
        """)
    
    del ROOM_CHALLENGES[challenge_id]

# تعديل الدالة القديمة get_ws_for_bot
def get_ws_for_bot(bot_username):
    """الحصول على WebSocket لبوت معين من المدير"""
    return conn_manager.get_bot_ws(bot_username)


async def handle_list_users_command(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == ".l":
        # الحصول على قائمة المستخدمين في الغرفة (هذا مثال، تحتاج لتنفيذ الطريقة الفعلية)
        users_in_room = await get_room_users(ws, room)  # تحتاج لتنفيذ هذه الدالة
        
        if not users_in_room:
            await send_group_msg(ws, room, "لا يوجد مستخدمين في الغرفة حالياً")
            return
        
        # إزالة البوت نفسه من القائمة إذا كان موجوداً
        users_in_room = [user for user in users_in_room if user != bot_username]
        
        if len(users_in_room) <= 6:
            # إذا كان عدد المستخدمين 6 أو أقل، عرضهم جميعاً في سطر واحد
            users_list = " | ".join(users_in_room)
            await send_group_msg(ws, room, f"المستخدمين في الغرفة:\n{users_list}")
        else:
            # إذا كان أكثر من 6، تقسيمهم إلى مجموعات من 8
            chunks = [users_in_room[i:i+8] for i in range(0, len(users_in_room), 8)]
            
            # إرسال المجموعة الأولى
            first_chunk = " | ".join(chunks[0])
            await send_group_msg(ws, room, f"المستخدمين في الغرفة (1/{len(chunks)}):\n{first_chunk}")
            
            # إذا كان هناك أكثر من مجموعة، إضافة أمر .nx للتنقل بينهم
            if len(chunks) > 1:
                await send_group_msg(ws, room, f"اكتب .nx لعرض المجموعة التالية ({len(chunks)-1} مجموعات باقية)")
                
                # تخزين حالة العرض للغرفة
                if 'user_lists' not in SUB_BOTS[bot_username]['rooms'][room]:
                    SUB_BOTS[bot_username]['rooms'][room]['user_lists'] = {}
                
                SUB_BOTS[bot_username]['rooms'][room]['user_lists']['current_chunk'] = 0
                SUB_BOTS[bot_username]['rooms'][room]['user_lists']['all_chunks'] = chunks
                save_bots_data()
    
    elif msg == ".nx":
        # معالجة أمر عرض المجموعة التالية
        if 'user_lists' not in SUB_BOTS[bot_username]['rooms'][room]:
            return
            
        user_lists = SUB_BOTS[bot_username]['rooms'][room]['user_lists']
        current = user_lists['current_chunk'] + 1
        chunks = user_lists['all_chunks']
        
        if current >= len(chunks):
            await send_group_msg(ws, room, "تم عرض جميع المجموعات")
            del SUB_BOTS[bot_username]['rooms'][room]['user_lists']
            save_bots_data()
            return
        
        # عرض المجموعة الحالية
        current_chunk = " | ".join(chunks[current])
        await send_group_msg(ws, room, f"المستخدمين في الغرفة ({current+1}/{len(chunks)}):\n{current_chunk}")
        
        # تحديث المؤشر
        SUB_BOTS[bot_username]['rooms'][room]['user_lists']['current_chunk'] = current
        save_bots_data()
        
        # إذا كانت هذه آخر مجموعة، حذف الحالة
        if current == len(chunks) - 1:
            await send_group_msg(ws, room, "هذه آخر مجموعة من المستخدمين")
            del SUB_BOTS[bot_username]['rooms'][room]['user_lists']
            save_bots_data()
        else:
            remaining = len(chunks) - current - 1
            await send_group_msg(ws, room, f"اكتب .nx لعرض المجموعة التالية ({remaining} مجموعات باقية)")

# دالة مساعدة للحصول على مستخدمي الغرفة (ستحتاج لتنفيذها حسب API الخاص بالشات)
async def get_room_users(ws, room):
    """الحصول على مستخدمي الغرفة"""
    try:
        if room in ROOM_USERS_CACHE:
            return list(ROOM_USERS_CACHE[room].keys())
        return []
    except:
        return []

def gen_random_str(length):
    """توليد نص عشوائي"""
    chars = string.ascii_lowercase + string.digits
    return ''.join(random.choice(chars) for _ in range(length))



# دالة لإنشاء لوحة تيك تاك تو
def create_tic_tac_toe_board():
    return [["⬜️" for _ in range(3)] for _ in range(3)]

# دالة لعرض لوحة تيك تاك تو
def display_tic_tac_toe(board):
    return "\n".join([" ".join(row) for row in board])

# دالة لإنشاء لعبة الذاكرة
def create_memory_game():
    emojis = ["🐶", "🐱", "🐭", "🐹", "🐰", "🦊", "🐻", "🐼"] * 2
    random.shuffle(emojis)
    return emojis

# دالة لعرض لوحة الذاكرة
def display_memory_game(cards, revealed):
    display = []
    for i in range(0, 16, 4):
        row = []
        for j in range(4):
            idx = i + j
            row.append(cards[idx] if revealed[idx] else "❓")
        display.append(" ".join(row))
    return "\n".join(display)

# دالة لتحقق من فوز في تيك تاك تو
def check_tic_tac_toe_winner(board):
    # Check rows
    for row in board:
        if row[0] == row[1] == row[2] != "⬜️":
            return row[0]
    
    # Check columns
    for col in range(3):
        if board[0][col] == board[1][col] == board[2][col] != "⬜️":
            return board[0][col]
    
    # Check diagonals
    if board[0][0] == board[1][1] == board[2][2] != "⬜️":
        return board[0][0]
    if board[0][2] == board[1][1] == board[2][0] != "⬜️":
        return board[0][2]
    
    # Check for tie
    if all(cell != "⬜️" for row in board for cell in row):
        return "تعادل"
    
    return None



def fix_bot_data(bot_username, room):
    """تصحيح بيانات البوت إذا كانت هناك مشكلة"""
    if bot_username not in SUB_BOTS:
        print(f"❌ البوت {bot_username} غير موجود في SUB_BOTS")
        return False
    
    if room not in SUB_BOTS[bot_username]['rooms']:
        print(f"❌ الغرفة {room} غير موجودة في بوت {bot_username}")
        return False
    
    # التأكد من وجود جميع الحقول المطلوبة
    room_data = SUB_BOTS[bot_username]['rooms'][room]
    
    if 'master' not in room_data:
        print(f"⚠️ البوت {bot_username} لا يحتوي على حقل master")
        # يمكننا محاولة استرجاع الماستر من مكان آخر أو تعيين افتراضي
        return False
    
    if 'additional_masters' not in room_data:
        room_data['additional_masters'] = []
        print(f"✅ تم إضافة حقل additional_masters للبوت {bot_username}")
    
    if 'welcome_settings' not in room_data:
        room_data['welcome_settings'] = {'enabled': True}
        print(f"✅ تم إضافة حقل welcome_settings للبوت {bot_username}")
    
    save_bots_data()
    print(f"✅ تم تصحيح بيانات البوت {bot_username} للغرفة {room}")
    return True





async def handle_admin_commands(ws, data, bot_username, is_silent):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if frm == bot_username:
        return

    # التحقق من صلاحيات المستخدم باستخدام النظام الجديد
    if not await is_room_master(frm, bot_username, room):
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        return

    bot_info = SUB_BOTS.get(bot_username, {})
    room_info = bot_info.get('rooms', {}).get(room, {})
    master_user = room_info.get('master')
    additional_masters = room_info.get('additional_masters', [])
    
    is_master = frm == master_user or frm in additional_masters
    if not is_master:
        return

    # أمر اختبار نظام الترحيب
    if msg == "wc!test":
        await test_welcome_system(ws, room, bot_username)
        return
    
    # معالجة أوامر الترحيب الأخرى
    if msg == "wc!on" or msg == "wc!off":
        await handle_welcome_setting(ws, data, bot_username)
        return
    
    if is_silent:
        return
    
    if msg.startswith('o!'):
        target = msg.split('!')[1].strip()
        await change_role(ws, room, target, TARGET_ROLE_OWNER, frm)
    elif msg.startswith('a!'):
        target = msg.split('!')[1].strip()
        await change_role(ws, room, target, TARGET_ROLE_ADMIN, frm)
    elif msg.startswith('m!'):
        target = msg.split('!')[1].strip()
        await change_role(ws, room, target, TARGET_ROLE_MEMBER, frm)
    elif msg.startswith('b!'):
        target = msg.split('!')[1].strip()
        await change_role(ws, room, target, TARGET_ROLE_OUTCAST, frm)
    elif msg.startswith('k!'):
        target = msg.split('!')[1].strip()
        await change_role(ws, room, target, TARGET_ROLE_KICK, frm)
    elif msg.startswith('mas!'):
        target = msg.split('!')[1].strip()
        await add_master(ws, bot_username, room, frm, target)
    elif msg.startswith('unmas!'):
        target = msg.split('!')[1].strip()
        await remove_master(ws, bot_username, room, frm, target)

async def handle_investment_commands(ws, data, bot_username, is_silent):
    """نظام الاستثمار المحسن"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    investment_data = load_investment_data()
    
    # نضمن أن بيانات المستخدم تحتوي على جميع الحقول المطلوبة
    user_data = investment_data.setdefault(frm, {
        'lands': [],
        'money': 1000,
        'last_claim': None,
        'level': 1,
        'xp': 0
    })
    
    if msg == "استثمار":
        lands_info = "\n".join([
            f"{idx+1}. أرض {INVESTMENT_FEATURES['land_types'][land_type]['name']} - السعر: {INVESTMENT_FEATURES['land_types'][land_type]['price']} - العائد: {calculate_yield(INVESTMENT_FEATURES['land_types'][land_type]['yield'], user_data)}"
            for idx, land_type in enumerate(INVESTMENT_FEATURES['land_types'])
        ])
        
        await send_group_msg(ws, room, f"""
💰 نظام الاستثمار المحسن 💰
رصيدك: {user_data['money']} نقطة | المستوى: {user_data['level']} | الخبرة: {user_data['xp']}/100
الحد الأقصى للأراضي: {INVESTMENT_FEATURES['max_lands']}

الأراضي المتاحة:
{lands_info}

مكافآت العائد:
- 3 أراضي: +10% عائد
- 5 أراضي: +20% عائد

الأوامر:
شراء [رقم] - لشراء أرض
ارضي - لعرض أراضيك
حصاد [رقم] - لحصاد الأرض
ترقية [رقم] - لترقية الأرض
بيع [رقم] - لبيع الأرض
        """)
    
    elif msg.startswith("شراء "):
        try:
            land_num = int(msg.split(" ")[1].strip())
            land_types = list(INVESTMENT_FEATURES['land_types'].keys())
            
            if 1 <= land_num <= len(land_types):
                land_type = land_types[land_num-1]
                land_info = INVESTMENT_FEATURES['land_types'][land_type]
                
                if len(user_data['lands']) >= INVESTMENT_FEATURES['max_lands']:
                    await send_group_msg(ws, room, f"⚠️ وصلت للحد الأقصى للأراضي ({INVESTMENT_FEATURES['max_lands']})")
                    return
                
                if user_data['money'] >= land_info['price']:
                    user_data['money'] -= land_info['price']
                    land_id = gen_random_str(8)
                    user_data['lands'].append({
                        'id': land_id,
                        'type': land_type,
                        'purchase_time': time.time(),
                        'ready': False
                    })
                    
                    # إضافة خبرة
                    user_data['xp'] += 10
                    if user_data['xp'] >= 100:
                        user_data['level'] += 1
                        user_data['xp'] = 0
                        await send_group_msg(ws, room, f"🎉 تهانينا! لقد وصلت إلى المستوى {user_data['level']}")
                    
                    investment_data[frm] = user_data
                    save_investment_data(investment_data)
                    
                    await send_group_msg(ws, room, f"""
✅ تم شراء أرض {land_info['name']} بنجاح!
- السعر: {land_info['price']}
- العائد: {calculate_yield(land_info['yield'], user_data)}
- وقت النضوج: {INVESTMENT_FEATURES['grow_time']//60} دقائق
رصيدك المتبقي: {user_data['money']}
                    """)
                    
                    asyncio.create_task(land_grow_complete(frm, land_id, room, bot_username))
                else:
                    await send_group_msg(ws, room, f"⚠️ رصيدك غير كافي! تحتاج {land_info['price']} لديك {user_data['money']}")
            else:
                await send_group_msg(ws, room, "⚠️ رقم الأرض غير صحيح")
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: شراء [رقم الأرض]")
    
    elif msg == "ارضي":
        if not user_data['lands']:
            await send_group_msg(ws, room, "⚠️ ليس لديك أي أراضي. استخدم 'استثمار' للشراء")
            return
        
        lands_info = []
        for idx, land in enumerate(user_data['lands'], 1):
            land_type = land['type']
            land_info = INVESTMENT_FEATURES['land_types'][land_type]
            status = "جاهزة للحصاد" if land['ready'] else "قيد النمو"
            
            if not land['ready']:
                time_left = max(0, INVESTMENT_FEATURES['grow_time'] - (time.time() - land['purchase_time']))
                status = f"تنضج بعد {int(time_left//60)}:{int(time_left%60):02d}"
            
            upgrade_info = ""
            if land_info['upgrade_to']:
                next_level = INVESTMENT_FEATURES['land_types'][land_info['upgrade_to']]
                upgrade_info = f" | الترقية: {next_level['name']} ({land_info['upgrade_cost']})"
            
            lands_info.append(f"{idx}. {land_info['name']} - {status} | العائد: {calculate_yield(land_info['yield'], user_data)}{upgrade_info}")
        
        await send_group_msg(ws, room, f"""
أراضيك ({len(user_data['lands'])}/{INVESTMENT_FEATURES['max_lands']}):
{chr(10).join(lands_info)}
رصيدك: {user_data['money']} | المستوى: {user_data['level']} | الخبرة: {user_data['xp']}/100
""")
    
    elif msg.startswith("حصاد "):
        try:
            land_idx = int(msg.split(" ")[1].strip()) - 1
            if 0 <= land_idx < len(user_data['lands']):
                land = user_data['lands'][land_idx]
                if land['ready']:
                    land_info = INVESTMENT_FEATURES['land_types'][land['type']]
                    yield_amount = calculate_yield(land_info['yield'], user_data)
                    
                    user_data['money'] += yield_amount
                    user_data['lands'].pop(land_idx)
                    
                    # إضافة خبرة
                    user_data['xp'] += 15
                    if user_data['xp'] >= 100:
                        user_data['level'] += 1
                        user_data['xp'] = 0
                        await send_group_msg(ws, room, f"🎉 تهانينا! لقد وصلت إلى المستوى {user_data['level']}")
                    
                    investment_data[frm] = user_data
                    save_investment_data(investment_data)
                    
                    await send_group_msg(ws, room, f"""
🎉 تم حصاد أرض {land_info['name']}!
+{yield_amount} نقطة (بما في ذلك المكافآت)
رصيدك الجديد: {user_data['money']}
                    """)
                else:
                    await send_group_msg(ws, room, "⚠️ الأرض ليست جاهزة بعد!")
            else:
                await send_group_msg(ws, room, "⚠️ رقم الأرض غير صحيح")
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: حصاد [رقم الأرض]")
    
    elif msg.startswith("ترقية "):
        try:
            land_idx = int(msg.split(" ")[1].strip()) - 1
            if 0 <= land_idx < len(user_data['lands']):
                land = user_data['lands'][land_idx]
                land_info = INVESTMENT_FEATURES['land_types'][land['type']]
                
                if not land_info['upgrade_to']:
                    await send_group_msg(ws, room, "⚠️ هذ�� الأرض لا يمكن ترقيتها أكثر")
                    return
                
                if land['ready']:
                    await send_group_msg(ws, room, "⚠️ يجب حصاد الأرض قبل ترقيتها")
                    return
                
                upgrade_cost = land_info['upgrade_cost']
                if user_data['money'] >= upgrade_cost:
                    user_data['money'] -= upgrade_cost
                    land['type'] = land_info['upgrade_to']
                    
                    # إضافة خبرة
                    user_data['xp'] += 20
                    if user_data['xp'] >= 100:
                        user_data['level'] += 1
                        user_data['xp'] = 0
                        await send_group_msg(ws, room, f"🎉 تهانينا! لقد وصلت إلى المستوى {user_data['level']}")
                    
                    investment_data[frm] = user_data
                    save_investment_data(investment_data)
                    
                    new_land_info = INVESTMENT_FEATURES['land_types'][land['type']]
                    await send_group_msg(ws, room, f"""
⚡ تم ترقية الأرض بنجاح!
- النوع الجديد: {new_land_info['name']}
- العائد الجديد: {calculate_yield(new_land_info['yield'], user_data)}
- التكلفة: {upgrade_cost}
رصيدك المتبقي: {user_data['money']}
                    """)
                else:
                    await send_group_msg(ws, room, f"⚠️ رصيدك غير كافي للترقية! تحتاج {upgrade_cost} لديك {user_data['money']}")
            else:
                await send_group_msg(ws, room, "⚠️ رقم الأرض غير صحيح")
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: ترقية [رقم الأرض]")
    
    elif msg.startswith("بيع "):
        try:
            land_idx = int(msg.split(" ")[1].strip()) - 1
            if 0 <= land_idx < len(user_data['lands']):
                land = user_data['lands'][land_idx]
                land_info = INVESTMENT_FEATURES['land_types'][land['type']]
                
                sell_price = int(land_info['price'] * INVESTMENT_FEATURES['sell_rate'])
                user_data['money'] += sell_price
                user_data['lands'].pop(land_idx)
                
                investment_data[frm] = user_data
                save_investment_data(investment_data)
                
                await send_group_msg(ws, room, f"""
💰 تم بيع أرض {land_info['name']}!
+{sell_price} نقطة (50% من سعر الشراء)
رصيدك الجديد: {user_data['money']}
                """)
            else:
                await send_group_msg(ws, room, "⚠️ رقم الأرض غير صحيح")
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: بيع [رقم الأرض]")

async def land_grow_complete(username, land_id, room, bot_username):
    await asyncio.sleep(INVESTMENT_FEATURES['grow_time'])
    
    investment_data = load_investment_data()
    if username in investment_data:
        user_data = investment_data[username]
        for land in user_data['lands']:
            if land['id'] == land_id:
                land['ready'] = True
                save_investment_data(investment_data)
                
                # إرسال إشعار للمستخدم إذا كان متصلاً
                ws = get_ws_for_bot(bot_username)
                if ws:
                    land_info = INVESTMENT_FEATURES['land_types'][land['type']]
                    await send_group_msg(ws, room, f"@{username} أرضك من نوع {land_info['name']} جاهزة للحصاد! اكتب 'ارضي' لرؤية أراضيك")
                break

async def start_treasure_system():
    global active_treasures
    
    while True:
        await asyncio.sleep(TREASURE_INTERVAL)
        
        # إنشاء كنوز جديدة في جميع الغرف النشطة
        current_time = time.time()
        for bot_username, bot_data in SUB_BOTS.items():
            if bot_data.get('silent', False):
                continue
                
            for room in bot_data['rooms']:
                # **أضف هذا التحقق**
                if not is_game_enabled(bot_username, room, "treasure"):
                    continue
                
                ws = get_ws_for_bot(bot_username)
                if ws and room not in active_treasures:
                    active_treasures[room] = {
                        'bot': bot_username,
                        'time': current_time,
                        'winner': None
                    }
                    
                    await send_group_msg(ws, room, f"""
💰 كنز الذهب 💰
ظهر كنز ثمين في الغرفة!
أول من يكتب 'كنز' يفوز بـ {GAME_POINTS['treasure']['win']} نقطة!
                    """)
        
        # انتظار 30 ثانية ثم إعلان النتائج
        await asyncio.sleep(30)
        
        # معالجة النتائج وتنظيف الكنوز
        for room, treasure in list(active_treasures.items()):
            ws = get_ws_for_bot(treasure['bot'])
            if ws:
                if treasure['winner']:
                    await send_group_msg(ws, room, f"🎉 @{treasure['winner']} فاز بالكنز وحصل على {GAME_POINTS['treasure']['win']} نقطة!")
                else:
                    await send_group_msg(ws, room, "⏱️ انتهى الوقت ولم يفز أحد بالكنز!")
            del active_treasures[room]

async def handle_treasure_claim(ws, data, bot_username, is_silent):
    global active_treasures
    
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "كنز" and room in active_treasures and not active_treasures[room]['winner']:
        active_treasures[room]['winner'] = frm
        update_user_points(frm, GAME_POINTS['treasure']['win'], "treasure")
        await send_group_msg(ws, room, f"🎉 @{frm} وجد الكنز أولاً! تمت إضافة {GAME_POINTS['treasure']['win']} نقطة إلى رصيده")

async def handle_word_game(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "كلمة":
        if room in WORD_GAMES:
            await send_group_msg(ws, room, f"⚠️ هناك لعبة كلمات نشطة بالفعل في هذه الغرفة! حاول تخمين الكلمة: {WORD_GAMES[room]['scrambled_word']}")
            return
        
        words = ["كمبيوتر", "هاتف", "سيارة", "طائرة", "كتاب", "قلم", "شمس", "قمر", "عراق", "مصر", "طرابلس", "افريقيا", "حائط", "باب", "سلم", "غساله", "مياه", "فلسطين", "غزه", "ارض", "جميل", "عماره", "طبيعه", "عشب", "قدم", "رأس", "جسد"]
        target_word = random.choice(words)
        scrambled_word = ''.join(random.sample(target_word, len(target_word)))
        
        WORD_GAMES[room] = {
            'target_word': target_word,
            'scrambled_word': scrambled_word,
            'start_time': time.time(),
            'creator': frm,
            'bot_username': bot_username,
            'winner': None
        }
        
        await send_group_msg(ws, room, f"""🎮 لعبة الكلمات 🎮
أعد ترتيب الأحرف لتكوين كلمة صحيحة:
{scrambled_word}
أول من يخمن الكلمة الصحيحة يفوز بـ {GAME_POINTS['word_game']['win']} نقطة!""")
        
        asyncio.create_task(end_word_game_if_not_completed(room))
        return
    
    if room in WORD_GAMES and not WORD_GAMES[room]['winner']:
        game = WORD_GAMES[room]
        if msg == game['target_word']:
            game['winner'] = frm
            update_user_points(frm, GAME_POINTS['word_game']['win'], "word_game")
            await send_group_msg(ws, room, f"""
🎉 @{frm} فاز باللعبة!
الكلمة الصحيحة كانت: {game['target_word']}
+{GAME_POINTS['word_game']['win']} نقطة تمت إضافتها إلى رصيده
            """)
            del WORD_GAMES[room]
        else:
            await send_group_msg(ws, room, "❌ إجابة خاطئة، حاول مرة أخرى!")

async def end_word_game_if_not_completed(room):
    await asyncio.sleep(30)
    
    if room in WORD_GAMES and not WORD_GAMES[room]['winner']:
        game = WORD_GAMES[room]
        ws = get_ws_for_bot(game['bot_username'])
        if ws:
            await send_group_msg(ws, room, f"⏱️ انتهى الوقت ولم يخمن أحد الكلمة الصحيحة! كانت الكلمة: {game['target_word']}")
        del WORD_GAMES[room]

async def handle_math_quiz(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "مسابقة":
        if room in MATH_QUIZZES:
            await send_group_msg(ws, room, f"⚠️ هناك مسابقة رياضيات نشطة بالفعل في هذه الغرفة! حاول حل المسألة: {MATH_QUIZZES[room]['question']}")
            return
        
        operations = ['+', '-', '*']
        num1 = random.randint(1, 20)
        num2 = random.randint(1, 20)
        operation = random.choice(operations)
        
        if operation == '+':
            answer = num1 + num2
        elif operation == '-':
            answer = num1 - num2
        else:
            answer = num1 * num2
        
        MATH_QUIZZES[room] = {
            'question': f"{num1} {operation} {num2}",
            'answer': answer,
            'start_time': time.time(),
            'creator': frm,
            'bot_username': bot_username,
            'winner': None
        }
        
        await send_group_msg(ws, room, f"""
🎮 مسابقة رياضيات 🎮
حل المسألة التالية:
{MATH_QUIZZES[room]['question']} = ?
أول من يحل المسألة بشكل صحيح يفوز بـ {GAME_POINTS['math_quiz']['win']} نقطة!
        """)
        
        asyncio.create_task(end_math_quiz_if_not_completed(room))
        return
    
    if room in MATH_QUIZZES and not MATH_QUIZZES[room]['winner']:
        game = MATH_QUIZZES[room]
        try:
            if int(msg) == game['answer']:
                game['winner'] = frm
                update_user_points(frm, GAME_POINTS['math_quiz']['win'], "math_quiz")
                await send_group_msg(ws, room, f"""
🎉 @{frm} فاز بالمسابقة!
الإجابة الصحيحة كانت: {game['answer']}
+{GAME_POINTS['math_quiz']['win']} نقطة تمت إضافتها إلى رصيده
                """)
                del MATH_QUIZZES[room]
            else:
                await send_group_msg(ws, room, "❌ إجابة خاطئة، حاول مرة أخرى!")
        except:
            await send_group_msg(ws, room, "⚠️ يرجى إدخال رقم صحيح فقط")

async def end_math_quiz_if_not_completed(room):
    await asyncio.sleep(30)
    
    if room in MATH_QUIZZES and not MATH_QUIZZES[room]['winner']:
        game = MATH_QUIZZES[room]
        ws = get_ws_for_bot(game['bot_username'])
        if ws:
            await send_group_msg(ws, room, f"⏱️ انتهى الوقت ولم يحل أحد المسألة! الإجابة الصحيحة كانت: {game['answer']}")
        del MATH_QUIZZES[room]

async def handle_restaurant_game(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "مطعم":
        # التحقق من التبريد
        can_play, remaining = check_cooldown(frm, 'restaurant')
        if not can_play:
            remaining_min = remaining // 60
            remaining_sec = remaining % 60
            await send_group_msg(ws, room, f"⏳ يجب الانتظار {remaining_min} دقائق و {remaining_sec} ثواني قبل طلب وجبة أخرى!")
            return
        
        if room in RESTAURANT_ORDERS:
            await send_group_msg(ws, room, "⚠️ هناك طلب قيد التحضير بالفعل في المطعم!")
            return
        
        menu_text = "🍽️ قائمة المطعم 🍽️\n"
        for num, item in RESTAURANT_MENU.items():
            menu_text += f"{num}. {item['name']} - السعر: {item['price']} - وقت التحضير: {item['prep_time']} ثانية\n"
        
        menu_text += "\nاكتب 'طلب [رقم الصنف]' لطلب الطعام\nمثال: طلب 1"
        await send_group_msg(ws, room, menu_text)
    
    elif msg.startswith("طلب "):
        item_num = msg.split(" ")[1].strip()
        if item_num in RESTAURANT_MENU:
            item = RESTAURANT_MENU[item_num]
            user_points = get_user_points(frm)
            
            if user_points >= item['price']:
                update_user_points(frm, -item['price'], "restaurant")
                order_id = gen_random_str(6)
                RESTAURANT_ORDERS[room] = {
                    'customer': frm,
                    'item': item['name'],
                    'price': item['price'],
                    'prep_time': item['prep_time'],
                    'start_time': time.time(),
                    'bot_username': bot_username,
                    'order_id': order_id
                }
                
                # تحديث وقت التبريد
                update_cooldown(frm, 'restaurant')
                
                await send_group_msg(ws, room, f"""
✅ تم تسجيل طلبك بنجاح!
رقم الطلب: {order_id}
الوقت المتبقي: {item['prep_time']} ثانية
يمكنك التتبع بأمر 'تتبع طلب'
                """)
                
                asyncio.create_task(prepare_restaurant_order(room))
            else:
                await send_group_msg(ws, room, f"⚠️ نقاطك غير كافية لطلب هذا الصنف. تحتاج إلى {item['price']} نقطة ولكن لديك فقط {user_points}")
        else:
            await send_group_msg(ws, room, "⚠️ رقم الصنف غير صحيح. اكتب 'مطعم' لرؤية القائمة")
    
    elif msg == "تتبع طلب":
        if room in RESTAURANT_ORDERS:
            order = RESTAURANT_ORDERS[room]
            elapsed = int(time.time() - order['start_time'])
            remaining = max(0, order['prep_time'] - elapsed)
            await send_group_msg(ws, room, f"""
⏳ حالة الطلب:
الطعام: {order['item']}
الوقت المتبقي: {remaining} ثانية
            """)
        else:
            await send_group_msg(ws, room, "⚠️ لا يوجد طلب نشط حالياً")

async def prepare_restaurant_order(room):
    try:
        if room not in RESTAURANT_ORDERS:
            return
        
        order = RESTAURANT_ORDERS[room]
        await asyncio.sleep(order['prep_time'])
        
        if room in RESTAURANT_ORDERS:
            reward = GAME_POINTS['restaurant']['win']
            update_user_points(order['customer'], reward, "restaurant")
            
            ws = get_ws_for_bot(order['bot_username'])
            if ws:
                await send_group_msg(ws, room, f"""🍽️ طلب جاهز!
الزبون: @{order['customer']}
الطلب: {order['item']}
تم إضافة {reward} نقطة إلى رصيدك كمكافأة!
رصيدك الحالي: {get_user_points(order['customer'])} نقطة""")
    finally:
        if room in RESTAURANT_ORDERS:
            del RESTAURANT_ORDERS[room]


async def handle_hangman_game(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "حبل":
        if room in HANGMAN_GAMES:
            game = HANGMAN_GAMES[room]
            masked_word = " ".join([letter if letter in game['guessed'] else "_" for letter in game['word']])
            await send_group_msg(ws, room, f"""
🎮 لعبة حبل (شنق) 🎮
الكلمة: {masked_word}
الحروف المحاولة: {', '.join(game['guessed'])}
المحاولات المتبقية: {6 - game['tries']}
أرسل حرفًا لتخمينه!
            """)
            return
        
        words = ["كمبيوتر", "هاتف", "سيارة", "طائرة", "كتاب", "قلم", "شمس", "قمر"]
        word = random.choice(words)
        HANGMAN_GAMES[room] = {
            'word': word,
            'guessed': [],
            'tries': 0,
            'creator': frm,
            'bot_username': bot_username
        }
        
        masked_word = " ".join(["_" for _ in word])
        await send_group_msg(ws, room, f"""
🎮 لعبة حبل (شنق) 🎮
الكلمة: {masked_word}
المحاولات المتبقية: 6
أرسل حرفًا لتخمينه!
        """)
        return
    
    if room in HANGMAN_GAMES:
        game = HANGMAN_GAMES[room]
        if len(msg) == 1 and msg.isalpha():
            if msg in game['guessed']:
                await send_group_msg(ws, room, f"⚠️ لقد خمنت هذا الحرف بالفعل!")
                return
            
            game['guessed'].append(msg)
            if msg not in game['word']:
                game['tries'] += 1
                await send_group_msg(ws, room, f"❌ الحرف {msg} غير موجود في الكلمة!")
            else:
                await send_group_msg(ws, room, f"✅ الحرف {msg} موجود في الكلمة!")
            
            masked_word = " ".join([letter if letter in game['guessed'] else "_" for letter in game['word']])
            
            if all(letter in game['guessed'] for letter in game['word']):
                update_user_points(frm, 150, "hangman")
                await send_group_msg(ws, room, f"""
🎉 @{frm} فاز باللعبة!
الكلمة الصحيحة: {game['word']}
+150 نقطة تمت إضافتها إلى رصيده
                """)
                del HANGMAN_GAMES[room]
                return
            
            if game['tries'] >= 6:
                await send_group_msg(ws, room, f"""
💀 انتهت المحاولات!
الكلمة الصحيحة كانت: {game['word']}
حظًا أوفر في المرة القادمة!
                """)
                del HANGMAN_GAMES[room]
                return
            
            await send_group_msg(ws, room, f"""
🎮 لعبة حبل (شنق) 🎮
الكلمة: {masked_word}
الحروف المحاولة: {', '.join(game['guessed'])}
المحاولات المتبقية: {6 - game['tries']}
            """)

async def handle_truth_or_dare(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "صراحة":
        if room in TRUTH_OR_DARE:
            await send_group_msg(ws, room, "⚠️ هناك جولة صراحة نشطة بالفعل!")
            return
        
        questions = [
            "ما هو أكثر شيء تخجل منه؟",
            "لو خيروك بين المال والحب، ماذا تختار؟",
            "ما هو أكبر خطأ ارتكبته في حياتك؟",
            "ما هو حلمك الذي لم يتحقق بعد؟",
            "ما هو أسوأ موقف مررت به؟"
        ]
        
        dares = [
            "قل أعز أصدقائك في الغرفة",
            "ارسل رسالة عشوائية لأول شخص في قائمة اتصالاتك",
            "غرد تغريدة غريبة على حسابك",
            "غير اسمك في الشات لمدة ساعة إلى 'أنا أحب البوت'",
            "قل نكتة سيئة للغرفة"
        ]
        
        TRUTH_OR_DARE[room] = {
            'current_player': frm,
            'questions': questions + dares
        }
        
        await send_group_msg(ws, room, f"""
🎮 لعبة صراحة 🎮
اللاعب الحالي: @{frm}
اختر:
1. سؤال صراحة
2. تحدٍ
أرسل '1' أو '2'
        """)
        return
    
    if room in TRUTH_OR_DARE:
        game = TRUTH_OR_DARE[room]
        if frm == game['current_player']:
            if msg == '1':
                question = random.choice([q for q in game['questions'] if q in questions])
                await send_group_msg(ws, room, f"""
@{frm} سؤال الصراحة:
{question}
أجب على السؤال خلال دقيقة!
                """)
            elif msg == '2':
                dare = random.choice([d for d in game['questions'] if d in dares])
                await send_group_msg(ws, room, f"""
@{frm} التحدي الخاص بك:
{dare}
أنجز التحدي خلال دقيقتين!
                """)
            else:
                await send_group_msg(ws, room, "⚠️ يرجى اختيار 1 لسؤال صراحة أو 2 لتحدي")
                return
            
            # اختيار لاعب جديد عشوائيًا
            users = await get_room_users(ws, room)
            users = [u for u in users if u != bot_username and u != frm]
            if users:
                new_player = random.choice(users)
                game['current_player'] = new_player
                await send_group_msg(ws, room, f"اللاعب التالي: @{new_player}")
            else:
                await send_group_msg(ws, room, "🎉 انتهت لعبة الصراحة!")
                del TRUTH_OR_DARE[room]

async def handle_tic_tac_toe(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "تيكتاكتو":
        if room in TIC_TAC_TOE_GAMES:
            game = TIC_TAC_TOE_GAMES[room]
            await send_group_msg(ws, room, f"""
🎮 لعبة تيك تاك تو 🎮
{display_tic_tac_toe(game['board'])}
اللاعب الحالي: @{game['players'][game['current_player']]}
أرسل رقم الصف والعمود (مثال: 1 2)
            """)
            return
        
        # البحث عن لاعب ثانٍ
        users = await get_room_users(ws, room)
        users = [u for u in users if u != bot_username]
        
        if len(users) < 2:
            await send_group_msg(ws, room, "⚠️ تحتاج إلى لاعبين على الأقل لبدء اللعبة!")
            return
        
        players = [frm]
        other_players = [u for u in users if u != frm]
        if other_players:
            players.append(random.choice(other_players))
        
        TIC_TAC_TOE_GAMES[room] = {
            'board': create_tic_tac_toe_board(),
            'players': players,
            'current_player': 0,
            'bot_username': bot_username
        }
        
        await send_group_msg(ws, room, f"""
🎮 لعبة تيك تاك تو 🎮
اللاعب @{players[0]} ➡️ ❌
اللاعب @{players[1]} ➡️ ⭕
{display_tic_tac_toe(TIC_TAC_TOE_GAMES[room]['board'])}
دور @{players[0]} (❌)
أرسل رقم الصف والعمود (مثال: 1 2)
        """)
        return
    
    if room in TIC_TAC_TOE_GAMES:
        game = TIC_TAC_TOE_GAMES[room]
        current_player = game['players'][game['current_player']]
        
        if frm != current_player:
            return
        
        try:
            row, col = map(int, msg.split())
            row -= 1
            col -= 1
            
            if 0 <= row < 3 and 0 <= col < 3:
                if game['board'][row][col] == "⬜️":
                    symbol = "❌" if game['current_player'] == 0 else "⭕"
                    game['board'][row][col] = symbol
                    
                    winner = check_tic_tac_toe_winner(game['board'])
                    if winner:
                        if winner == "تعادل":
                            await send_group_msg(ws, room, f"""
🎮 نهاية اللعبة - تعادل!
{display_tic_tac_toe(game['board'])}
                            """)
                        else:
                            winner_player = game['players'][0] if winner == "❌" else game['players'][1]
                            update_user_points(winner_player, 200, "tic_tac_toe")
                            await send_group_msg(ws, room, f"""
🎉 @{winner_player} فاز باللعبة! (+200 نقطة)
{display_tic_tac_toe(game['board'])}
                            """)
                        del TIC_TAC_TOE_GAMES[room]
                        return
                    
                    # تبديل اللاعب
                    game['current_player'] = 1 - game['current_player']
                    next_player = game['players'][game['current_player']]
                    
                    await send_group_msg(ws, room, f"""
{display_tic_tac_toe(game['board'])}
دور @{next_player} ({"⭕" if game['current_player'] == 1 else "❌"})
أرسل رقم الصف والعمود (مثال: 1 2)
                    """)
                else:
                    await send_group_msg(ws, room, "⚠️ هذه الخلية محجوزة بالفعل!")
            else:
                await send_group_msg(ws, room, "⚠️ يرجى إدخال أرقام بين 1 و 3")
        except:
            await send_group_msg(ws, room, "⚠️ استخدم الصيغة: رقم الصف ثم رقم العمود (مثال: 1 2)")

async def handle_memory_game(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "ذاكرة":
        if room in MEMORY_GAMES:
            game = MEMORY_GAMES[room]
            await send_group_msg(ws, room, f"""
🎮 لعبة الذاكرة 🎮
{display_memory_game(game['cards'], game['revealed'])}
اللاعب الحالي: @{frm}
أرسل رقم البطاقة (1-16) لقلبها
            """)
            return
        
        MEMORY_GAMES[room] = {
            'cards': create_memory_game(),
            'revealed': [False] * 16,
            'players': {},
            'current_player': frm,
            'bot_username': bot_username
        }
        
        await send_group_msg(ws, room, f"""
🎮 لعبة الذاكرة 🎮
{display_memory_game(MEMORY_GAMES[room]['cards'], MEMORY_GAMES[room]['revealed'])}
اللاعب الأول: @{frm}
أرسل رقم البطاقة (1-16) لقلبها
        """)
        return
    
    if room in MEMORY_GAMES:
        game = MEMORY_GAMES[room]
        if frm != game['current_player']:
            return
        
        try:
            card_num = int(msg) - 1
            if 0 <= card_num < 16:
                if game['revealed'][card_num]:
                    await send_group_msg(ws, room, "⚠️ هذه البطاقة مكشوفة بالفعل!")
                    return
                
                game['revealed'][card_num] = True
                revealed_count = sum(game['revealed'])
                
                # إذا كان عدد البطاقات المكشوفة زوجي، نتحقق من التطابق
                if revealed_count % 2 == 0:
                    revealed_indices = [i for i, v in enumerate(game['revealed']) if v]
                    last_two = revealed_indices[-2:]
                    
                    if game['cards'][last_two[0]] == game['cards'][last_two[1]]:
                        if frm not in game['players']:
                            game['players'][frm] = 0
                        game['players'][frm] += 1
                        await send_group_msg(ws, room, f"""
🎉 @{frm} وجد تطابقًا!
{display_memory_game(game['cards'], game['revealed'])}
لديك الآن {game['players'][frm]} أزواج
                        """)
                        
                        # التحقق من انتهاء اللعبة
                        if all(game['revealed']):
                            winner = max(game['players'].items(), key=lambda x: x[1])
                            update_user_points(winner[0], 250, "memory_game")
                            await send_group_msg(ws, room, f"""
🎉 @{winner[0]} فاز باللعبة بـ {winner[1]} أزواج! (+250 نقطة)
                            """)
                            del MEMORY_GAMES[room]
                            return
                    else:
                        # إخفاء البطاقات بعد تأخير
                        await send_group_msg(ws, room, f"""
❌ لا يوجد تطابق!
{display_memory_game(game['cards'], game['revealed'])}
                        """)
                        await asyncio.sleep(3)
                        game['revealed'][last_two[0]] = False
                        game['revealed'][last_two[1]] = False
                        
                        # تبديل اللاعب
                        users = await get_room_users(ws, room)
                        users = [u for u in users if u != bot_username]
                        if len(users) > 1:
                            next_player = random.choice([u for u in users if u != frm])
                            game['current_player'] = next_player
                            await send_group_msg(ws, room, f"""
دور @{next_player}
{display_memory_game(game['cards'], game['revealed'])}
أرسل رقم البطاقة (1-16) لقلبها
                            """)
                            return
                
                await send_group_msg(ws, room, f"""
{display_memory_game(game['cards'], game['revealed'])}
أرسل رقم البطاقة التالية (1-16)
                """)
            else:
                await send_group_msg(ws, room, "⚠️ يرجى إدخال رقم بين 1 و 16")
        except:
            await send_group_msg(ws, room, "⚠️ يرجى إدخال رقم البطاقة فقط (1-16)")



import yt_dlp
import asyncio
import json
import time
from urllib.parse import urlparse

async def send_group_msg_audio(ws, room, sender, audio_data, isSpeechTxt=False):
    """
    إرسال رسالة صوتية محسنة
    """
    try:
        if not audio_data or not audio_data.get('url'):
            await send_group_msg(ws, room, f"【{sender}】\n❌ خطأ في تحضير الصوت")
            return False

        print(f"🎵 بدء إرسال صوت: {audio_data.get('title', 'Unknown')}")
        
        youtube_url = audio_data.get('url', '')
        
        if 'youtube.com' in youtube_url or 'youtu.be' in youtube_url:
            print(f"🔗 رابط يوتيوب، جاري استخراج الصوت...")
            try:
                ydl_opts = {
                    'format': 'bestaudio/best',
                    'quiet': True,
                    'no_warnings': True,
                    'skip_download': True,
                    'extract_flat': False,
                    'force-ipv4': True,
                    'socket_timeout': 10,
                    'source_address': '0.0.0.0',
                }
                
                with yt_dlp.YoutubeDL(ydl_opts) as ydl:
                    info = ydl.extract_info(youtube_url, download=False)
                    
                    formats = info.get('formats', [])
                    audio_formats = []
                    
                    for fmt in formats:
                        if fmt.get('acodec') != 'none' and fmt.get('vcodec') == 'none':
                            bitrate = fmt.get('abr', 0) or 0
                            audio_formats.append({
                                'url': fmt['url'],
                                'ext': fmt.get('ext', 'mp3'),
                                'abr': bitrate,
                                'format': fmt.get('format', ''),
                                'format_id': fmt.get('format_id', '')
                            })
                    
                    if audio_formats:
                        best_audio = max(audio_formats, key=lambda x: x['abr'])
                        audio_data['url'] = best_audio['url']
                        audio_data['codec'] = best_audio.get('ext', 'mp3')
                        # **التصحيح هنا: استخدام %s بدلاً من %d للـ bitrate**
                        audio_data['bitrate'] = f"{best_audio.get('abr', 128)}k"
                        
                        print(f"✅ تم استخراج رابط صوتي حقيقي:")
                        print(f"   التنسيق: {best_audio['ext']}")
                        print(f"   الجودة: {best_audio['abr']}kbps")
                        print(f"   الرابط: {best_audio['url'][:100]}...")
                        
                        if 'duration' not in audio_data or audio_data['duration'] == 0:
                            audio_data['duration'] = info.get('duration', 180)
                    else:
                        print(f"❌ لم يتم العثور على تنسيق صوتي مناسب")
                        if formats:
                            audio_data['url'] = formats[0]['url']
                        else:
                            audio_data['url'] = info.get('url', youtube_url)
            except Exception as e:
                print(f"⚠️ خطأ في استخراج الصوت: {str(e)}")
        
        if not audio_data['url'].startswith('http'):
            print(f"❌ رابط غير صالح: {audio_data['url']}")
            await send_group_msg(ws, room, f"【{sender}】\n❌ رابط الصوت غير صالح")
            return False

        duration = audio_data.get('duration', 0)
        if duration <= 0:
            duration = 180
            audio_data['duration'] = duration
            
        print(f"⏱️ مدة الصوت: {duration} ثانية")
        
        if duration > 600:
            # **التصحيح: استخدام str() أو f-string**
            await send_group_msg(ws, room, 
                f"【{sender}】\n❌ المدة طويلة جداً ({duration:.0f} ثانية)\n"
                f"يجب أن تكون أقل من 10 دقائق"
            )
            return False

        jsonbody = {
            HANDLER: HANDLER_ROOM_MESSAGE,
            "id": gen_random_str(20),
            "room": room,
            "type": MSG_TYPE_AUDIO,
            "url": audio_data['url'],
            "body": f"🎵 {audio_data.get('title', 'أغنية')} - طلب: @{sender}",
            "length": str(duration),
            'codec': audio_data.get('codec', 'mp3'),
            'bitrate': audio_data.get('bitrate', '192k'),
            'mime_type': 'audio/mpeg',
            # **التصحيح: تحويل إلى int لتجنب float**
            'file_size': str(int(duration * 16000)),
        }
        
        print(f"📤 جاري إرسال بيانات الصوت...")
        print(f"   العنوان: {audio_data.get('title', 'Unknown')}")
        print(f"   الغرفة: {room}")
        print(f"   المرسل: {sender}")
        
        await ws.send(json.dumps(jsonbody, ensure_ascii=False))
        
        print(f"✅ تم إرسال بيانات الصوت بنجاح")
        
        LAST_PLAYED_MUSIC[room] = {
            'url': audio_data['url'],
            'title': audio_data.get('title', 'أغنية'),
            'sender': sender,
            'time': time.time(),
            'duration': duration
        }
        
        return True
            
    except Exception as e:
        print(f"❌ خطأ في إرسال الصوت: {str(e)}")
        import traceback
        traceback.print_exc()
        await send_group_msg(ws, room, f"【{sender}】\n❌ فشل إرسال الصوت")
        return False


async def play_music_in_room(ws, room, requester, music_info):
    """
    تشغيل الموسيقى في غرفة معينة
    """
    try:
        print(f"🎵 بدء تشغيل الأغنية في {room}")
        print(f"   العنوان: {music_info.get('title', 'Unknown')}")
        
        if not music_info or not music_info.get('url'):
            await send_group_msg(ws, room,
                f"❌ @{requester}\nبيانات الأغنية غير كاملة"
            )
            return
        
        title = music_info.get('title', 'أغنية')
        duration = music_info.get('duration', 0)
        minutes = int(duration // 60)  # **تحويل إلى int**
        seconds = int(duration % 60)   # **تحويل إلى int**
        
        info_msg = f"""
🎼━━━━━━━━━━━━━━━━━━━━
   🎵 **تم العثور على:**
   
   📌 **العنوان:** {title[:60]}
   ⏱️ **المدة:** {minutes}:{seconds:02d}
   🎤 **طلب:** @{requester}
   🏠 **الغرفة:** {room}
   
   ⏳ جاري التشغيل...
🎼━━━━━━━━━━━━━━━━━━━━
        """
        await send_group_msg(ws, room, info_msg)
        
        await asyncio.sleep(0.5)
        
        print(f"📤 جاري إرسال الصوت...")
        success = await send_group_msg_audio(ws, room, requester, music_info)
        
        if success:
            await asyncio.sleep(1)
            success_msg = f"""
✅━━━━━━━━━━━━━━━━━━━━
   🎉 **تم التشغيل بنجاح!**
   
   🎵 {title[:50]}
   👤 @{requester}
   👍 استمتع بالأغنية!
✅━━━━━━━━━━━━━━━━━━━━
            """
            await send_group_msg(ws, room, success_msg)
            print(f"✅ تم تشغيل الأغنية بنجاح")
        else:
            await send_group_msg(ws, room,
                f"❌ @{requester}\nفشل تشغيل الأغنية"
            )
            print(f"❌ فشل تشغيل الأغنية")
            
    except Exception as e:
        print(f"❌ خطأ في play_music_in_room: {str(e)}")
        import traceback
        traceback.print_exc()
        await send_group_msg(ws, room,
            f"❌ @{requester}\nحدث خطأ أثناء التشغيل"
        )

# **الآن تعريف الدالة handle_music_play بشكل صحيح**
async def handle_music_play(ws, data, bot_username, is_silent):
    """
    معالجة أمر تشغيل الموسيقى
    """
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    print(f"🎵 معالجة أمر موسيقي: {msg} من @{frm}")
    
    if not msg.startswith("play "):
        return
    
    search_query = msg.split(" ", 1)[1] if " " in msg else ""
    
    if not search_query:
        await send_group_msg(ws, room, 
            f"🎵 @{frm}\n❌ اكتب اسم الأغنية بعد play\nمثال: play أغنية الحب"
        )
        return
    
    await send_group_msg(ws, room, 
        f"🔍 @{frm}\nجاري البحث عن: {search_query[:50]}..."
    )
    
    # البحث عن الموسيقى
    music_list = search_music_enhanced(search_query, max_results=5)
    
    if not music_list:
        await send_group_msg(ws, room,
            f"🎵 @{frm}\n❌ لم أجد: {search_query}\n⚠️ جرب اسم آخر"
        )
        return
    
    # إذا كان هناك خيارات متعددة
    if len(music_list) > 1:
        options_msg = f"""
🎵 **اختر أغنية للعضو @{frm}:**

"""
        for i, music in enumerate(music_list[:5], 1):
            title = music['title']
            if len(title) > 45:
                title = title[:42] + "..."
            
            duration = music['duration']
            minutes = duration // 60
            seconds = duration % 60
            
            options_msg += f"**{i}.** {title}\n"
            options_msg += f"   ⏱️ {minutes}:{seconds:02d} | 👤 {music.get('channel', 'Unknown')[:20]}\n\n"
        
        options_msg += f"**📝 ارسل رقم الأغنية (1, 2, 3...)**"
        
        await send_group_msg(ws, room, options_msg)
        
        # تخزين الخيارات
        cache_key = f"{room}_{frm}"
        MUSIC_CACHE[cache_key] = {
            'options': music_list,
            'time': time.time(),
            'query': search_query
        }
        
        # تنظيف بعد 60 ثانية
        asyncio.create_task(clear_music_cache(cache_key))
        return
    
    # إذا كانت هناك نتيجة واحدة فقط
    music_info = music_list[0]
    await play_music_in_room(ws, room, frm, music_info)
# في قسم الثوابت أضف:
BATTLESHIP_GAMES = {}
BATTLESHIP_BOARD_SIZE = 5
BATTLESHIP_SYMBOLS = {
    'hit': '💥',
    'miss': '❌',
    'ship': '🚢',
    'empty': '🌊'
}
ARABIC_TO_ENGLISH = {
    'ا': 'A', 'أ': 'A', 'ب': 'B', 'ت': 'C', 'ث': 'D',
    'ج': 'E', 'ح': 'F', 'خ': 'G', 'د': 'H', 'ذ': 'I',
    'ر': 'J', 'ز': 'K', 'س': 'L', 'ش': 'M', 'ص': 'N',
    'ض': 'O', 'ط': 'P', 'ظ': 'Q', 'ع': 'R', 'غ': 'S',
    'ف': 'T', 'ق': 'U', 'ك': 'V', 'ل': 'W', 'م': 'X',
    'ن': 'Y', 'ه': 'Z'
}

# الدوال المساعدة الجديدة:
def create_empty_board():
    return [[BATTLESHIP_SYMBOLS['empty'] for _ in range(BATTLESHIP_BOARD_SIZE)] 
            for _ in range(BATTLESHIP_BOARD_SIZE)]

def place_ships(board):
    ships = {'carrier': 3, 'battleship': 2, 'submarine': 1}
    board_copy = [row.copy() for row in board]
    for ship, size in ships.items():
        placed = False
        while not placed:
            if random.choice([True, False]):
                x = random.randint(0, BATTLESHIP_BOARD_SIZE - 1)
                y = random.randint(0, BATTLESHIP_BOARD_SIZE - size)
                if all(board_copy[x][y+i] == BATTLESHIP_SYMBOLS['empty'] for i in range(size)):
                    for i in range(size):
                        board_copy[x][y+i] = BATTLESHIP_SYMBOLS['ship']
                    placed = True
            else:
                x = random.randint(0, BATTLESHIP_BOARD_SIZE - size)
                y = random.randint(0, BATTLESHIP_BOARD_SIZE - 1)
                if all(board_copy[x+i][y] == BATTLESHIP_SYMBOLS['empty'] for i in range(size)):
                    for i in range(size):
                        board_copy[x+i][y] = BATTLESHIP_SYMBOLS['ship']
                    placed = True
    return board_copy

def display_board(board, hide_ships=False):
    header = "   " + " ".join([chr(65+i) for i in range(BATTLESHIP_BOARD_SIZE)]) + "\n"
    board_str = ""
    for i, row in enumerate(board):
        row_display = [BATTLESHIP_SYMBOLS['empty'] if cell == BATTLESHIP_SYMBOLS['ship'] and hide_ships else cell 
                      for cell in row]
        board_str += f"{i+1} |" + "|".join(row_display) + "|\n"
    return header + board_str

def all_ships_sunk(board):
    return all(cell != BATTLESHIP_SYMBOLS['ship'] for row in board for cell in row)


def generate_bot_profile(bot_username, is_silent=False, room_name="", master_username=""):
    """بروفايل مختصر مع اسم الغرفة"""
    
    if not master_username:
        master_username = MASTER_ACCOUNT
    
    # إضافة اسم الغرفة فقط
    profile_html = f"""</font><br><font color='#2E86AB'>━━━━━━━━━━━━━━━━━━━━</font><br>
<font color='#6F42C1'><b>Developed by:</b></font><br>
<font color='#DC3545'><b>SEF SY</b></font><br>
<font color='#FF9800'><b>Bot Owner: {master_username}</b></font><br>
<font color='#17A2B8'><b>🌐 Website:- XMAFIA</b></font><br>
<font color='#28a745'>🏠 Room: {room_name}</font> <font color='#495057'>"""
    
    return profile_html

def get_room_master_for_profile(bot_username, room_name=""):
    """الحصول على الماستر الحقيقي للغرفة"""
    
    # 1. البحث في النظام الجديد للماسترين (room_masters)
    if bot_username in ROOM_MASTERS:
        for room, masters in ROOM_MASTERS[bot_username].items():
            if not room_name or room == room_name:
                if masters:  # إذا كانت هناك قائمة ماسترين
                    # محاولة العثور على الماستر الرئيسي (مالك الغرفة)
                    # أولاً نبحث في النظام القديم
                    if bot_username in SUB_BOTS and room in SUB_BOTS[bot_username].get('rooms', {}):
                        old_master = SUB_BOTS[bot_username]['rooms'][room].get('master', '')
                        if old_master and old_master in masters:
                            return old_master
                    
                    # إذا لم نجد، نعود لأول ماستر في القائمة
                    return masters[0]
    
    # 2. البحث في النظام القديم (SUB_BOTS)
    if bot_username in SUB_BOTS:
        for room, room_info in SUB_BOTS[bot_username].get('rooms', {}).items():
            if not room_name or room == room_name:
                master = room_info.get('master', '')
                if master:
                    return master
    
    # 3. إذا لم نجد، نستخدم الماستر الرئيسي للنظام
    return MASTER_ACCOUNT

def generate_bot_profile(bot_username, is_silent=False, room_name="", master_username=""):
    """بروفايل يعرض الماستر الحقيقي للغرفة مع اختصار الاسم الطويل"""
    
    # إذا لم يتم توفير الماستر، نبحث عنه
    if not master_username:
        master_username = get_room_master_for_profile(bot_username, room_name)
    
    # اختصار اسم الماستر إذا كان طويلاً
    # نأخذ أول 10 أحرف فقط ثم نضيف ثلاث نقاط
    if len(master_username) > 10:
        # نقسم الاسم على @ إذا كان موجوداً
        if '@' in master_username:
            parts = master_username.split('@')
            if len(parts) > 1:
                # نأخذ أول 8 أحرف من الجزء الأول ثم نضيف @ والجزء الثاني مختصر
                first_part = parts[0][:10] + '...' if len(parts[0]) > 8 else parts[0]
                master_display = f"{first_part}@{parts[1][:5]}..." if len(parts[1]) > 5 else f"{first_part}@{parts[1]}"
            else:
                master_display = master_username[:10] + '...'
        else:
            master_display = master_username[:10] + '...'
    else:
        master_display = master_username
    
    # اختصار اسم الغرفة إذا كان طويلاً
    room_display = room_name[:15] + '...' if len(room_name) > 15 else room_name
    
    profile_html = f"""<p style='background-color:white'><big><big><big><big><font color='black'>𝕥𝕩𝕓𝕠𝕥</font></big></big></big></big></p><br><small>Master : {master_display} | Room : {room_display} </small><br><br><small>Developer : <font color='red'>xmafia</font> | Admin : سـ♀∫♥∫♂°◦.حلــب.◦°♂∫♥∫♀ــيدة | bawa<font color='blue'></font></small><br><br>𝐒𝐞𝐧𝐝 +𝐇𝐞𝐥𝐩 𝐓𝐨 𝐆𝐞𝐭 𝐒𝐭𝐚𝐫𝐭𝐞𝐝<br><br>https://txbot.ct.ws
    """
    
    return profile_html

def convert_coordinate(coord):
    """تحويل الإحداثيات العربية إلى إنجليزية"""
    if coord[0] in ARABIC_TO_ENGLISH:
        return ARABIC_TO_ENGLISH[coord[0]] + coord[1:]
    return coord

# معالجة تحديات السفينة الحربية:
async def handle_battleship_challenge(ws, data, bot_username, is_silent):
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if not is_silent and  msg == "سفينه":
        # البحث عن تحدٍ ينتظر منافساً
        for game in BATTLESHIP_GAMES.values():
            if not is_silent and game['status'] == 'waiting' and game['player1'] != frm:
                game['player2'] = frm
                game['room2'] = room
                game['bot2'] = bot_username
                game['status'] = 'playing'
                game['board2'] = place_ships(create_empty_board())
                game['attack_board2'] = create_empty_board()
                game['current_player'] = game['player1']
                
                await send_group_msg(ws, room, f"🎮 لقد قبلت تحدي السفينة الحربية مع @{game['player1']}!")
                await start_battleship_game(game)
                return
        
        # إنشاء تحد جديد
        game_id = f"battleship_{int(time.time())}"
        BATTLESHIP_GAMES[game_id] = {
            'player1': frm,
            'room1': room,
            'bot1': bot_username,
            'board1': place_ships(create_empty_board()),
            'attack_board1': create_empty_board(),
            'player2': None,
            'room2': None,
            'bot2': None,
            'board2': None,
            'attack_board2': None,
            'status': 'waiting',
            'current_player': None
        }
        
        await send_group_msg(ws, room, f"""
🎮 تحد جديد في السفينة الحربية 🎮
تم إنشاء التحدي بواسطة @{frm}
بإنتظار لاعب من غرفة أخرى للانضمام
استخدم الأمر 'سفينه' في غرفتك للانضمام
        """)
        
        async def expire():
            await asyncio.sleep(300)
            if game_id in BATTLESHIP_GAMES and BATTLESHIP_GAMES[game_id]['status'] == 'waiting':
                await send_group_msg(ws, room, "⏱️ انتهى الوقت ولم يقبل أحد التحدي")
                del BATTLESHIP_GAMES[game_id]
        
        asyncio.create_task(expire())

async def start_battleship_game(game):
    player1_msg = f"""
🎮 بدأت لعبة السفينة الحربية!
أنت تلعب ضد @{game['player2']}
لوحة سفنك:
{display_board(game['board1'])}
لوحة هجماتك:
{display_board(game['attack_board1'])}
أرسل 'ضرب [حرف][رقم]' مثل 'ضرب A1'
    """
    
    player2_msg = f"""
🎮 بدأت لعبة السفينة الحربية!
أنت تلعب ضد @{game['player1']}
لوحة سفنك:
{display_board(game['board2'])}
لوحة هجماتك:
{display_board(game['attack_board2'])}
انتظر دورك...
    """
    
    ws1 = get_ws_for_bot(game['bot1'])
    if ws1:
        await send_group_msg(ws1, game['room1'], player1_msg)
    
    ws2 = get_ws_for_bot(game['bot2'])
    if ws2:
        await send_group_msg(ws2, game['room2'], player2_msg)

# معالجة حركات اللعب:
async def process_battleship_move(ws, data, bot_username, is_silent):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # البحث عن اللعبة
    game = None
    for g in BATTLESHIP_GAMES.values():
        if (g['room1'] == room and g['player1'] == frm) or (g['room2'] == room and g['player2'] == frm):
            game = g
            break
    
    if not game or game['status'] != 'playing' or game['current_player'] != frm:
        return
    
    if not msg.lower().startswith("ضرب "):
        return
    
    try:
        coord = msg[4:].strip().upper()
        if len(coord) < 2:
            raise ValueError("إحداثيات غير كاملة")
        
        # تحويل الحروف العربية
        coord = convert_coordinate(coord)
        
        col = ord(coord[0]) - ord('A')
        row = int(coord[1:]) - 1
        
        if not (0 <= row < BATTLESHIP_BOARD_SIZE and 0 <= col < BATTLESHIP_BOARD_SIZE):
            raise ValueError("إحداثيات خارج النطاق")
        
        # تحديد اللوحات
        if frm == game['player1']:
            attack_board = game['attack_board1']
            defense_board = game['board2']
            opponent_ws = get_ws_for_bot(game['bot2'])
            opponent_room = game['room2']
            opponent_name = game['player2']
        else:
            attack_board = game['attack_board2']
            defense_board = game['board1']
            opponent_ws = get_ws_for_bot(game['bot1'])
            opponent_room = game['room1']
            opponent_name = game['player1']
        
        if attack_board[row][col] != BATTLESHIP_SYMBOLS['empty']:
            await send_group_msg(ws, room, "⚠️ هذه الخلية تم استهدافها مسبقاً!")
            return
        
        # معالجة الضربة
        if defense_board[row][col] == BATTLESHIP_SYMBOLS['ship']:
            attack_board[row][col] = BATTLESHIP_SYMBOLS['hit']
            defense_board[row][col] = BATTLESHIP_SYMBOLS['hit']
            result = "💥 إصابة مباشرة!"
            
            if all_ships_sunk(defense_board):
                game['status'] = 'finished'
                update_user_points(frm, 300, "battleship")
                update_user_points(opponent_name, -50, "battleship")
                
                await send_group_msg(ws, room, f"""
🎉 @{frm} فاز بلعبة السفينة الحربية!
+300 نقطة تمت إضافتها إلى رصيدك
                """)
                
                if opponent_ws:
                    await send_group_msg(opponent_ws, opponent_room, f"""
💢 لقد خسرت في لعبة السفينة الحربية ضد @{frm}
-50 نقطة من رصيدك
                    """)
                
                # إزالة اللعبة من القائمة
                for game_id, g in list(BATTLESHIP_GAMES.items()):
                    if g == game:
                        del BATTLESHIP_GAMES[game_id]
                return
        else:
            attack_board[row][col] = BATTLESHIP_SYMBOLS['miss']
            defense_board[row][col] = BATTLESHIP_SYMBOLS['miss']
            result = "❌ إصابة خاطئة!"
            game['current_player'] = opponent_name
        
        # إرسال النتائج
        await send_group_msg(ws, room, f"""
🎯 نتيجة الضربة:
الموقع: {coord}
{result}
لوحة هجماتك:
{display_board(attack_board)}
{'⏳ دورك مرة أخرى!' if game['current_player'] == frm else '⏳ انتظر دورك'}
        """)
        
        if opponent_ws:
            await send_group_msg(opponent_ws, opponent_room, f"""
🎯 @{frm} قام بالهجوم على {coord}
{result}
لوحة دفاعك:
{display_board(defense_board, hide_ships=True)}
{'⏳ دورك الآن!' if game['current_player'] == opponent_name else '⏳ انتظر دورك'}
            """)
    
    except Exception as e:
        await send_group_msg(ws, room, f"⚠️ خطأ: {str(e)}. استخدم: ضرب [حرف][رقم] مثل ضرب A1 أو ضرب أ١")



async def send_music_to_all_rooms(ws, room, frm, music_info):
    """إرسال الموسيقى لجميع الغرف مع تحسين الأداء"""
    try:
        if not music_info or not music_info.get('url'):
            await send_group_msg(ws, room, f"【{frm}】\n❌ لم يتم العثور على الموسيقى")
            return

        # 1. إرسال للغرفة الأصلية
        await send_group_msg(ws, room,
            f"🎼┏━━━━━━━━━━━━━━━━━━┓\n"
            f"📌┃ العنوان: {music_info.get('title', 'غير معروف')}\n"
            f"👤┃ المطلوب بواسطة: @{frm}\n"
            f"⏳┃ المدة: {music_info.get('duration', 0)} ثانية\n"
            f"🎧┃ جاري التشغيل...\n"
            f"┗━━━━━━━━━━━━━━━━━━┛"
        )
        
        # إرسال الصوت
        await send_group_msg_audio(ws, room, frm, music_info)
        
        # 2. إرسال لغرف البوتات الأخرى (بحد أقصى 5 غرف)
        bot_counter = 0
        max_bots = 5  # لتجنب الحمل الزائد
        
        for sub_bot, bot_data in SUB_BOTS.items():
            if bot_counter >= max_bots:
                break
                
            if not bot_data.get('silent', False) and sub_bot != bot_username:
                bot_ws = get_ws_for_bot(sub_bot)
                if bot_ws:
                    for bot_room in bot_data['rooms']:
                        if bot_room != room and bot_counter < max_bots:
                            try:
                                await send_group_msg(bot_ws, bot_room,
                                    f"🎼┏━━━━━━━━━━━━━━━━━━┓\n"
                                    f"📌┃ {music_info.get('title', 'غير معروف')}\n"
                                    f"👤┃ من @{frm} في {room}\n"
                                    f"🎧┃ يتم البث الآن...\n"
                                    f"┗━━━━━━━━━━━━━━━━━━┛"
                                )
                                await send_group_msg_audio(bot_ws, bot_room, frm, music_info)
                                bot_counter += 1
                                await asyncio.sleep(1)  # تأخير بين الإرسالات
                            except Exception as e:
                                print(f"❌ Error sending to {bot_room}: {e}")
                                continue

        # 3. رسالة تأكيد
        await send_group_msg(ws, room,
            f"✅┏━━━━━━━━━━━━━━━━━━┓\n"
            f"🎉┃ تم البث بنجاح!\n"
            f"📡┃ تم الإرسال لـ {bot_counter} غرفة أخرى\n"
            f"📌┃ {music_info.get('title', 'غير معروف')}\n"
            f"┗━━━━━━━━━━━━━━━━━━┛"
        )

    except Exception as e:
        print(f"❌ Error in broadcast: {str(e)}")
        await send_group_msg(ws, room, f"❌ حدث خطأ في البث: {str(e)[:50]}")
async def show_gift_list(ws, room):
    """عرض قائمة الهدايا مقسمة لثلاث مجموعات"""
    try:
        response = "🎁 قائمة الهدايا المتاحة (30 هدية):\n"
        
        # المجموعة الأولى (1-10)
        response += "\n【 المجموعة 1 】\n"
        response += "\n".join([f"{g['id']}- {g['symbol']} {g['name']}" for g in GIFT_LIST[:10]])
        
        # المجموعة الثانية (11-20)
        response += "\n\n【 المجموعة 2 】\n"
        response += "\n".join([f"{g['id']}- {g['symbol']} {g['name']}" for g in GIFT_LIST[10:20]])
        
        # المجموعة الثالثة (21-30)
        response += "\n\n【 المجموعة 3 】\n"
        response += "\n".join([f"{g['id']}- {g['symbol']} {g['name']}" for g in GIFT_LIST[20:30]])
        
        await send_group_msg(ws, room, response)
    except Exception as e:
        print(f"Error showing gift list: {str(e)}")
        await send_group_msg(ws, room, "⚠️ حدث خطأ في عرض قائمة الهدايا")
async def send_gift(ws, data, bot_username, room, sender, target, gift_id):
    """إرسال هدية إلى مستخدم"""
    try:
        gift_id = int(gift_id)
        if gift_id < 1 or gift_id > 30:
            await send_group_msg(ws, room, "⚠️ رقم الهدية يجب أن يكون بين 1 و 30")
            return
        
        gift = GIFT_LIST[gift_id-1]
        
        # إرسال إشعار لجميع الغرف
        gift_message = (
            f"『🎁』 𝐆𝐢𝐟𝐭 𝐀𝐥𝐞𝐫𝐭\n"
            f"『👤』 𝐅𝐫𝐨𝐦: @{sender}\n"
            f"『💝』 𝐆𝐢𝐟𝐭: {gift['symbol']} {gift['name']}\n"
            f"『👥』 𝐓𝐨: @{target}\n"
            f"『🏠』 𝐑𝐨𝐨𝐦: {room}"
        )
        
        # إرسال للغرفة الحالية
        await send_group_msg(ws, room, gift_message)
        
        # إرسال لباقي الغرف
        for bot_name, bot_data in SUB_BOTS.items():
            if bot_name != bot_username:  # لا ترسل لنفس البوت
                for room_name in bot_data['rooms']:
                    try:
                        bot_ws = get_ws_for_bot(bot_name)
                        if bot_ws and room_name != room:  # لا ترسل للغرفة الأصلية مرة أخرى
                            await send_group_msg(bot_ws, room_name, gift_message)
                    except Exception as e:
                        print(f"Error sending gift to {room_name}: {str(e)}")
        
        await send_group_msg(ws, room, f"✅ تم إرسال هدية {gift['symbol']} إلى @{target} بنجاح!")
        
    except ValueError:
        await send_group_msg(ws, room, "⚠️ يجب أن يكون رقم الهدية رقماً صحيحاً")
    except Exception as e:
        print(f"Error sending gift: {str(e)}")
        await send_group_msg(ws, room, "⚠️ حدث خطأ أثناء إرسال الهدية")



async def handle_friend_request(ws, data):
    """معالجة طلبات الصداقة تلقائياً"""
    try:
        handler = data.get(HANDLER, '')
        msg_type = data.get('type', '')
        from_user = data.get('from', '')
        
        print(f"🔔 حدث جديد: {handler} | {msg_type} من {from_user}")
        
        # طلب صداقة جديد
        if handler == "friend_request" or msg_type == "friend_request":
            requesting_user = from_user or data.get('username', '')
            
            if not requesting_user:
                return
            
            # قبول الطلب تلقائياً
            await accept_friend_request(ws, requesting_user)
            
            # تسجيل الطلب
            await log_friend_request(requesting_user, "accepted")
            
            # إرسال رسالة ترحيب
            await send_welcome_message_to_new_friend(ws, requesting_user)
            
            print(f"✅ تم قبول طلب صداقة من @{requesting_user} تلقائياً")
        
        # رسالة خاصة جديدة (قد تكون من صديق جديد)
        elif handler == HANDLER_CHAT_MESSAGE:
            await handle_private_message(ws, data)
            
    except Exception as e:
        print(f"❌ خطأ في معالجة طلب الصداقة: {str(e)}")

async def accept_friend_request(ws, username):
    """قبول طلب الصداقة تلقائياً"""
    try:
        accept_data = {
            "handler": "friend_response",
            "id": gen_random_str(20),
            "username": username,
            "response": "accept"
        }
        
        await ws.send(json.dumps(accept_data, ensure_ascii=False))
        print(f"✅ تم إرسال قبول الصداقة لـ @{username}")
        
    except Exception as e:
        print(f"❌ خطأ في قبول الصداقة: {str(e)}")

async def send_welcome_message_to_new_friend(ws, username):
    """إرسال رسالة ترحيب للصديق الجديد"""
    try:
        welcome_msg = f"""
🎉 **مرحباً بك كصديق جديد!**

✅ تم قبول طلب الصداقة تلقائياً

🤖 **أنا بوت TX BOT SYSTEM**
يمكنني مساعدتك في:
• إضافة بوتات للغرف
• تشغيل الموسيقى
• الألعاب والترفيه

📋 **لرؤية الأوامر المتاحة:**
اكتب `help` أو `مساعدة`
        """
        
        await send_pvt_msg(ws, username, welcome_msg)
        
    except Exception as e:
        print(f"❌ خطأ في إرسال رسالة الترحيب: {str(e)}")


async def log_friend_request(username, status="accepted"):
    """تسجيل طلبات الصداقة"""
    try:
        log_data = []
        
        if os.path.exists(FRIEND_REQUESTS_LOG):
            with open(FRIEND_REQUESTS_LOG, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
        
        log_entry = {
            "username": username,
            "status": status,
            "timestamp": datetime.now().isoformat(),
            "auto_accepted": True
        }
        
        log_data.append(log_entry)
        
        # حفظ آخر 100 طلب فقط
        if len(log_data) > 100:
            log_data = log_data[-100:]
        
        with open(FRIEND_REQUESTS_LOG, 'w', encoding='utf-8') as f:
            json.dump(log_data, f, ensure_ascii=False, indent=2)
        
    except Exception as e:
        print(f"❌ خطأ في تسجيل طلب الصداقة: {e}")


async def handle_private_message(ws, data):
    """معالجة الرسائل الخاصة من الأصدقاء"""
    try:
        msg = data.get(MSG_BODY, '').strip()
        frm = data.get(MSG_FROM, '')
        
        if not msg or not frm:
            return
        
        # تجاهل الرسائل من البوت نفسه
        if frm == MAIN_BOT_ID:
            return
        
        print(f"📩 رسالة خاصة من @{frm}: {msg[:50]}...")
        
        # معالجة الأوامر في الرسائل الخاصة
        if msg.lower() in ["help", "مساعدة", "الاوامر"]:
            await send_help_to_friend(ws, frm)
        
        elif msg.lower() in ["شكراً", "thanks", "thank you"]:
            await send_pvt_msg(ws, frm, "❤️ العفو! دائماً في خدمتك")
        
        elif msg.lower() in ["مرحبا", "اهلا", "hello", "hi"]:
            await send_pvt_msg(ws, frm, f"مرحباً @{frm} 👋 كيف يمكنني مساعدتك؟")
            
    except Exception as e:
        print(f"❌ خطأ في معالجة الرسالة الخاصة: {str(e)}")

async def send_help_to_friend(ws, username):
    """إرسال قائمة الأوامر للصديق"""
    help_msg = f"""
🎯 **قائمة الأوامر المتاحة:**

🤖 **إضافة بوتات للغرف:**
• `tx@yozr@pass@room` - إضافة بوت ناطق
• `hb@yozr@pass@room` - إضافة بوت صامت

📊 **معلومات النظام:**
• `stats` - إحصائيات النظام
• `list bots` - البوتات النشطة

🗑️ **إدارة البوتات:**
• `del@username` - حذف بوت

💬 **التواصل:**
• يمكنك التحدث معي مباشرة
• جميع طلبات الصداقة مقبولة تلقائياً

━━━━━━━━━━━━━━━━━━━━
⚡ **مميزات النظام:**
• قبول تلقائي لطلبات الصداقة ✅
• إضافة بوتات تلقائية ⚡
• دعم متعدد الغرف 🏠
━━━━━━━━━━━━━━━━━━━━
👑 **المطور:** @{MASTER_ACCOUNT}
    """
    
    await send_pvt_msg(ws, username, help_msg)






async def handle_gift_commands(ws, data, bot_username, is_silent):
    """معالجة جميع أوامر الهدايا"""
    if is_silent:
        return
    
    try:
        msg = data.get(MSG_BODY, "").strip().lower()
        sender = data.get(MSG_FROM, "")
        room = data.get("room", "")
        
        if not msg or not sender or not room:
            return
        
        # عرض القائمة
        if msg == "l!gf":
            await show_gift_list(ws, room)
            return
        
        # إرسال هدية
        if msg.startswith("gf@"):
            parts = [p.strip() for p in msg.split("@") if p.strip()]
            if len(parts) >= 3:
                target = parts[1]
                gift_id = parts[2]
                
                if target.lower() == sender.lower():
                    await send_group_msg(ws, room, "⚠️ لا يمكنك إرسال هدية لنفسك!")
                    return
                    
                await send_gift(ws, data, bot_username, room, sender, target, gift_id)
            else:
                await send_group_msg(ws, room, "⚠️ صيغة خاطئة! استخدم: gf@المستلم@رقم_الهدية")
    except Exception as e:
        print(f"Error handling gift command: {str(e)}")


async def handle_broadcast_command(ws, data, bot_username, is_silent):
    """
    معالجة أمر البث من الحساب الرئيسي إلى جميع الغرف
    """
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')

    # التحقق من أن المرسل هو الحساب الرئيسي وأن الأمر يبدأ بـ all@
    if frm == MASTER_ACCOUNT and msg.startswith("all@"):
        message_content = msg[4:].strip()  # إزالة all@ من البداية
        
        if not message_content:
            await send_group_msg(ws, room, "⚠️ يرجى كتابة الرسالة بعد all@")
            return
            
        # إرسال الرسالة إلى جميع الغرف عبر البوتات الناطقة
        for sub_bot, bot_data in SUB_BOTS.items():
            if not bot_data.get('silent', False):  # نرسل فقط عبر البوتات الناطقة
                for room_name in bot_data['rooms']:
                    try:
                        sub_ws = get_ws_for_bot(sub_bot)
                        if sub_ws:
                            await send_group_msg(sub_ws, room_name, 
                                f"{message_content}\n\n"
                                f"✅ 𝙰 𝙼𝙴𝚂𝚂𝙰𝙶𝙴 𝙵𝚁𝙾𝙼 𝚃𝙷𝙴 𝙰𝙳𝙼𝙸𝙽"
                            )
                    except Exception as e:
                        print(f"Error broadcasting to {room_name}: {e}")

        # إرسال تأكيد للحساب الرئيسي
        await send_group_msg(ws, room, f"✅ تم إرسال الرسالة إلى جميع الغرف بنجاح")



def load_verified_users():
    """تحميل قائمة المستخدمين الموثوقين من الملف"""
    try:
        if os.path.exists(VERIFIED_USERS_FILE):
            with open(VERIFIED_USERS_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        print(f"خطأ في تحميل المستخدمين الموثوقين: {e}")
    return []

def save_verified_users(verified_users):
    """حفظ قائمة المستخدمين الموثوقين إلى الملف"""
    try:
        with open(VERIFIED_USERS_FILE, 'w', encoding='utf-8') as f:
            json.dump(verified_users, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ المستخدمين الموثوقين: {e}")

def is_user_verified(username):
    """التحقق إذا كان المستخدم موثوقًا"""
    # التحقق إذا كان الحساب من الماسترين الرئيسيين أو المساعدين
    if username == MASTER_ACCOUNT or username in MASTER_ASSISTANTS:
        return True
    
    verified_users = load_verified_users()
    return username in verified_users

async def verify_user(ws, master_username, new_user):
    """توثيق مستخدم جديد"""
    # السماح للماستر الرئيسي والمساعدين
    if master_username != MASTER_ACCOUNT and master_username not in MASTER_ASSISTANTS:
        return False
    
    verified_users = load_verified_users()
    if new_user not in verified_users:
        verified_users.append(new_user)
        save_verified_users(verified_users)
        
        # إرسال رسالة تأكيد
        await send_pvt_msg(ws, master_username, f"✅ تم توثيق الحساب @{new_user} بنجاح")
        
        # إرسال رسالة للمستخدم الجديد
        try:
            await send_pvt_msg(ws, new_user, f"""
🎉 **تم توثيق حسابك بنجاح!**

✅ تم توثيق حسابك بواسطة @{master_username}
🤖 الآن يمكنك استخدام جميع ميزات البوت

📋 **الأوامر المتاحة الآن:**
• سمعني/تشغيل - لتشغيل الموسيقى
• سباق - لعبة السباق
• كلمة - لعبة الكلمات
• مسابقة - مسابقة رياضيات
• مطعم - لعبة المطعم
• استثمار - نظام الاستثمار
• وحتى الألعاب الأخرى

🌟 **استمتع بتجربة كاملة!**
            """)
        except:
            pass
        
        return True
    return False

# هذا النظام يعمل مباشرة مع سيرفر chatp.net

class UserListManager:
    """مدير قوائم المستخدمين"""
    
    def __init__(self):
        self.user_lists = {}  # {room_bot: {"chunks": [], "index": 0, "time": 0, "user": ""}}
    
    def generate_key(self, room, bot_username):
        """توليد مفتاح فريد"""
        return f"{room}_{bot_username}"
    
    async def process_l_command(self, ws, frm, room, bot_username):
        """معالجة الأمر .l"""
        try:
            # 1. الحصول على المستخدمين
            users = await self.get_current_users(ws, room)
            
            # 2. إزالة البوت نفسه
            users = [u for u in users if u != bot_username]
            
            if not users:
                await send_group_msg(ws, room, "👻 لا يوجد مستخدمين في الغرفة")
                return
            
            # 3. إذا كانوا 8 أو أقل
            if len(users) <= 8:
                await self.send_single_list(ws, room, users)
                return
            
            # 4. تقسيم إلى مجموعات
            chunks = [users[i:i+8] for i in range(0, len(users), 8)]
            
            # 5. حفظ البيانات
            key = self.generate_key(room, bot_username)
            self.user_lists[key] = {
                "chunks": chunks,
                "index": 0,
                "time": time.time(),
                "user": frm,
                "total": len(users)
            }
            
            # 6. إرسال المجموعة الأولى
            await self.send_chunk(ws, room, chunks[0], 1, len(chunks), len(users))
            
            # 7. تنظيف بعد 5 دقائق
            asyncio.create_task(self.cleanup(key))
            
        except Exception as e:
            print(f"❌ خطأ في الأمر .l: {str(e)}")
            await send_group_msg(ws, room, "⚠️ حدث خطأ في جلب قائمة المستخدمين")
    
    async def process_nx_command(self, ws, frm, room, bot_username):
        """معالجة الأمر .nx"""
        try:
            key = self.generate_key(room, bot_username)
            
            if key not in self.user_lists:
                await send_group_msg(ws, room, "⚠️ استخدم .l أولاً")
                return
            
            data = self.user_lists[key]
            
            # التحقق من المستخدم
            if data["user"] != frm:
                return
            
            # التحقق من المهلة
            if time.time() - data["time"] > 300:
                await send_group_msg(ws, room, "⏰ انتهت المهلة، استخدم .l مجدداً")
                del self.user_lists[key]
                return
            
            # الحصول على المجموعة التالية
            next_index = data["index"] + 1
            chunks = data["chunks"]
            
            if next_index >= len(chunks):
                await send_group_msg(ws, room, "✅ تم عرض جميع المستخدمين")
                del self.user_lists[key]
                return
            
            # تحديث الفهرس
            data["index"] = next_index
            data["time"] = time.time()
            
            # إرسال المجموعة
            await self.send_chunk(ws, room, chunks[next_index], next_index + 1, len(chunks), data["total"])
            
            # إذا كانت آخر مجموعة
            if next_index == len(chunks) - 1:
                del self.user_lists[key]
                
        except Exception as e:
            print(f"❌ خطأ في الأمر .nx: {str(e)}")
    
    async def get_current_users(self, ws, room):
        """الحصول على المستخدمين الحاليين"""
        try:
            # هذه الطريقة تعتمد على كيفية حصولك على المستخدمين من السيرفر
            # قد تحتاج لتعديلها حسب API السيرفر
            
            # الطريقة 1: إذا كان السيرفر يدعم طلب المستخدمين
            users_request = {
                "handler": "get_users",
                "id": gen_random_str(20),
                "room": room
            }
            
            await ws.send(json.dumps(users_request))
            
            # انتظار الرد
            try:
                response = await asyncio.wait_for(ws.recv(), timeout=3.0)
                data = json.loads(response)
                
                if data.get("type") == "users" and "list" in data:
                    return data["list"]
            except asyncio.TimeoutError:
                print(f"⏰ مهلة في الحصول على مستخدمي {room}")
            
            # الطريقة 2: استخدام المخزن المؤقت
            if room in ROOM_USERS_CACHE:
                return list(ROOM_USERS_CACHE[room].keys())
            
            return []
            
        except Exception as e:
            print(f"❌ خطأ في الحصول على المستخدمين: {str(e)}")
            return []
    
    async def send_single_list(self, ws, room, users):
        """إرسال قائمة واحدة"""
        users_text = "\n".join([f"• @{user}" for user in users])
        message = f"""
👥 **المستخدمين في الغرفة ({len(users)})**:
{users_text}
        """
        await send_group_msg(ws, room, message)
    
    async def send_chunk(self, ws, room, chunk, current, total, overall_total):
        """إرسال مجموعة من المستخدمين"""
        users_text = "\n".join([f"• @{user}" for user in chunk])
        message = f"""
👥 **المستخدمين في الغرفة ({overall_total})**:

**📄 المجموعة {current}/{total}:**
{users_text}
        """
        
        if current < total:
            message += f"\n➡️ اكتب **.nx** لعرض المجموعة التالية"
        else:
            message += f"\n✅ هذه آخر مجموعة"
        
        await send_group_msg(ws, room, message)
    
    async def cleanup(self, key):
        """تنظيف البيانات"""
        await asyncio.sleep(300)
        if key in self.user_lists:
            del self.user_lists[key]
            print(f"🧹 تم تنظيف ذاكرة القائمة: {key}")



# إضافة دوال إدارة الماسترين لكل غرفة
def load_room_masters():
    """تحميل الماسترين لكل غرفة من الملف"""
    global ROOM_MASTERS
    try:
        if os.path.exists(ROOM_MASTERS_FILE):
            with open(ROOM_MASTERS_FILE, 'r', encoding='utf-8') as f:
                ROOM_MASTERS = json.load(f)
            print(f"✅ تم تحميل {sum(len(masters) for rooms in ROOM_MASTERS.values() for masters in rooms.values())} ماستر")
    except Exception as e:
        print(f"❌ خطأ في تحميل الماسترين: {e}")
        ROOM_MASTERS = {}

def save_room_masters():
    """حفظ الماسترين لكل غرفة إلى الملف"""
    try:
        with open(ROOM_MASTERS_FILE, 'w', encoding='utf-8') as f:
            json.dump(ROOM_MASTERS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ الماسترين")
    except Exception as e:
        print(f"❌ خطأ في حفظ الماسترين: {e}")

async def is_room_master(username, bot_username, room):
    """التحقق إذا كان المستخدم ماستر في هذه الغرفة المحددة"""
    # 1. التحقق من الماسترين المخصصين للغرفة
    if (bot_username in ROOM_MASTERS and 
        room in ROOM_MASTERS[bot_username] and 
        username in ROOM_MASTERS[bot_username][room]):
        return True
    
    # 2. التحقق من الماستر القديم (للتوافق)
    bot_info = SUB_BOTS.get(bot_username, {})
    room_info = bot_info.get('rooms', {}).get(room, {})
    
    master_user = room_info.get('master')
    additional_masters = room_info.get('additional_masters', [])
    
    return (username == master_user) or (username in additional_masters)

async def add_room_master(bot_username, room, new_master):
    """إضافة ماستر جديد لغرفة محددة"""
    if bot_username not in ROOM_MASTERS:
        ROOM_MASTERS[bot_username] = {}
    
    if room not in ROOM_MASTERS[bot_username]:
        ROOM_MASTERS[bot_username][room] = []
    
    if new_master not in ROOM_MASTERS[bot_username][room]:
        ROOM_MASTERS[bot_username][room].append(new_master)
        save_room_masters()
        return True
    return False

async def remove_room_master(bot_username, room, master_to_remove):
    """إزالة ماستر من غرفة محددة"""
    if (bot_username in ROOM_MASTERS and 
        room in ROOM_MASTERS[bot_username] and 
        master_to_remove in ROOM_MASTERS[bot_username][room]):
        
        ROOM_MASTERS[bot_username][room].remove(master_to_remove)
        
        # إذا أصبحت القائمة فارغة، نحذف الغرفة
        if not ROOM_MASTERS[bot_username][room]:
            del ROOM_MASTERS[bot_username][room]
        
        # إذا أصبح البوت فارغاً، نحذفه
        if not ROOM_MASTERS[bot_username]:
            del ROOM_MASTERS[bot_username]
        
        save_room_masters()
        return True
    return False

async def list_room_masters(ws, bot_username, room):
    """عرض قائمة الماسترين لغرفة محددة"""
    masters = []
    
    # إضافة الماسترين الجدد
    if bot_username in ROOM_MASTERS and room in ROOM_MASTERS[bot_username]:
        masters.extend(ROOM_MASTERS[bot_username][room])
    
    # إضافة الماستر القديم (للتوافق)
    bot_info = SUB_BOTS.get(bot_username, {})
    room_info = bot_info.get('rooms', {}).get(room, {})
    
    master_user = room_info.get('master')
    if master_user and master_user not in masters:
        masters.append(master_user)
    
    additional_masters = room_info.get('additional_masters', [])
    for master in additional_masters:
        if master not in masters:
            masters.append(master)
    
    return list(set(masters))

# دالة للتحقق من صلاحيات الماستر في جميع الأوامر
async def check_master_permission(frm, bot_username, room):
    """التحقق من صلاحيات الماستر لأي أمر"""
    return await is_room_master(frm, bot_username, room)


# إضافة أوامر إدارة الماسترين لكل غرفة
async def handle_room_master_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر إدارة الماسترين لكل غرفة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر أولاً
    if not await is_room_master(frm, bot_username, room):
        return
    
    print(f"👑 [{bot_username}] معالجة أمر الماستر: {msg} من {frm} في {room}")


    if msg.startswith("b#"):
        tr = msg[2:]
        await only_baned(ws, room, tr)
        await send_group_msg(ws, room, f"🚫 تم حظر المستخدم\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
    
    if msg.startswith("o#"):
        tr = msg[2:]
        await only_owner(ws, room, tr)
        await send_group_msg(ws, room, f"👑 تمت الترقية مالك\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
    
    if msg.startswith("a#"):
        tr = msg[2:]
        await only_admin(ws, room, tr)
        await send_group_msg(ws, room, f"🔰 تمت الترقية مشرف\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
    
    if msg.startswith("m#"):
        tr = msg[2:]
        await only_member(ws, room, tr)
        await send_group_msg(ws, room, f"👤 تم التنزيل عضو\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
    
    if msg.startswith("b#"):
        tr = msg[2:]
        await only_baned(ws, room, tr)
        await send_group_msg(ws, room, f"🚫 تم حظر المستخدم\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
    
    if msg.startswith("n#"):
        tr = msg[2:]
        await only_none(ws, room ,tr)
        await send_group_msg(ws, room, f"⚫ تمت إزالة الرتبة\n👤 الآيدي: {tr}\n🛠️ بواسطة: {frm}")
async def only_member(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: CHANGE_ROLE, ROOM: room, USERR: tr, TTT: TARGET_ROLE_MEMBER}
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))

async def only_none(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: CHANGE_ROLE, ROOM: room, USERR: tr, TTT: TARGET_ROLE_NONE}
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))

async def only_owner(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: CHANGE_ROLE, ROOM: room, USERR: tr, TTT: TARGET_ROLE_OWNER}
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))

async def only_admin(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: CHANGE_ROLE, ROOM: room, USERR: tr, TTT: TARGET_ROLE_ADMIN }
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))
  
async def only_kick(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: TARGET_ROLE_KICK, ROOM: room, USERR: tr, TTT: "none" }
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))

async def kick__im(ws, room, frm):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: TARGET_ROLE_KICK, ROOM: room, USERR: frm, TTT: "none" }
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))

async def only_baned(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: CHANGE_ROLE, ROOM: room, USERR: tr, TTT: TARGET_ROLE_OUTCAST}
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))


    if msg.startswith("k#"):
        tr = msg[2:]
        await only_kick(ws, room ,tr)
        await send_group_msg(ws, room, f"ۦ🚼⧽ تم الطرد\nۦ🆔⧽ {tr}\nۦ🚻⧽ بواسطة\nۦ💟⧽ {frm}")


    # إضافة ماستر جديد +master@username
    if msg.startswith("+master@"):
        try:
            new_master = msg.split("@")[1].strip()
            
            if not new_master:
                await send_group_msg(ws, room, "⚠️ يرجى كتابة اسم المستخدم بعد +master@")
                return
            
            # التحقق إذا كان الماستر الرئيسي
            bot_info = SUB_BOTS.get(bot_username, {})
            room_info = bot_info.get('rooms', {}).get(room, {})
            master_user = room_info.get('master', '')
            
            # فقط الماستر الرئيسي يمكنه إضافة ماسترين
            if frm != master_user:
                await send_group_msg(ws, room, "⚠️ فقط الماستر الرئيسي يمكنه إضافة ماسترين جدد")
                return
            
            if await add_room_master(bot_username, room, new_master):
                await send_group_msg(ws, room, f"""
✅ تم إضافة @{new_master} كماستر للغرفة

📋 **الصلاحيات الممنوحة:**
• إدارة الردود المخصصة (rd@)
• إدارة الترحيب (wc@)
• إدارة المستخدمين (p@)
• الوصول للأوامر الإدارية
                """)
            else:
                await send_group_msg(ws, room, f"⚠️ @{new_master} هو ماستر بالفعل")
                
        except Exception as e:
            await send_group_msg(ws, room, f"⚠️ خطأ: {str(e)}")
    
    # إزالة ماستر -master@username
    elif msg.startswith("-master@"):
        try:
            master_to_remove = msg.split("@")[1].strip()
            
            if not master_to_remove:
                await send_group_msg(ws, room, "⚠️ يرجى كتابة اسم المستخدم بعد -master@")
                return
            
            # التحقق إذا كان الماستر الرئيسي
            bot_info = SUB_BOTS.get(bot_username, {})
            room_info = bot_info.get('rooms', {}).get(room, {})
            master_user = room_info.get('master', '')
            
            # فقط الماستر الرئيسي يمكنه إزالة ماسترين
            if frm != master_user:
                await send_group_msg(ws, room, "⚠️ فقط الماستر الرئيسي يمكنه إزالة ماسترين")
                return
            
            # لا يمكن للماستر الرئيسي إزالة نفسه
            if master_to_remove == master_user:
                await send_group_msg(ws, room, "⚠️ لا يمكن إزالة الماستر الرئيسي")
                return
            
            if await remove_room_master(bot_username, room, master_to_remove):
                await send_group_msg(ws, room, f"✅ تم إزالة @{master_to_remove} من قائمة الماسترين")
            else:
                await send_group_msg(ws, room, f"⚠️ @{master_to_remove} ليس ماستر في هذه الغرفة")
                
        except Exception as e:
            await send_group_msg(ws, room, f"⚠️ خطأ: {str(e)}")
    
    # عرض قائمة الماسترين masters
    elif msg == "masters":
        masters_list = await list_room_masters(ws, bot_username, room)
        
        if masters_list:
            masters_text = "\n".join([f"🔹 @{master}" for master in masters_list])
            await send_group_msg(ws, room, f"""
👑 **قائمة الماسترين للغرفة {room}:**

{masters_text}

📊 **المجموع:** {len(masters_list)} ماستر
            """)
        else:
            await send_group_msg(ws, room, "⚠️ لا يوجد ماسترين مسجلين لهذه الغرفة")
    
    # تصدير قائمة الماسترين export@masters
    elif msg == "export@masters":
        masters_list = await list_room_masters(ws, bot_username, room)
        
        if masters_list:
            export_data = {
                "bot": bot_username,
                "room": room,
                "masters": masters_list,
                "export_time": datetime.now().isoformat(),
                "exported_by": frm
            }
            
            export_file = f"masters_export_{bot_username}_{room}_{int(time.time())}.json"
            with open(export_file, 'w', encoding='utf-8') as f:
                json.dump(export_data, f, ensure_ascii=False, indent=2)
            
            await send_group_msg(ws, room, f"""
📤 **تم تصدير قائمة الماسترين:**
• الملف: {export_file}
• عدد الماسترين: {len(masters_list)}
• الوقت: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}
            """)
        else:
            await send_group_msg(ws, room, "⚠️ لا يوجد ماسترين للتصدير")




# إنشاء مدير عالمي
user_list_manager = UserListManager()


async def roomom(ws, data):
    xx = {HANDLER: "profile_update", ID: gen_random_str(20), TYPE: "verify_uid", "value": "hkckTbmsyDbzo4uBkwUHhWSd4GC3"}
    await ws.send(json.dumps(xx))
    xpx = {HANDLER: "register_fcm2", ID: gen_random_str(20), TYPE: "fttAyoGFQ_i4FQK_uRyL8x:APA91bHkvptJeynSVhIzMdQ0zuhnhcWyGEggNpsbWp8x9omYSOqwb-RzKa-0Cudu4ksBue064JnUMI9saQn-nghHZHShIqUNZWoNP4lr_Jq9ERXaR7iLDeWch9FOuxpTyvhJ515dMuj_"}
    await ws.send(json.dumps(xpx))

    #

async def memory_cleaner():
    """
    تنظيف الذاكرة المؤقتة بانتظام
    """
    while True:
        try:
            await asyncio.sleep(3600)  # كل ساعة
            
            # تنظيف الملفات المؤقتة
            temp_files = [
                "temp_*.mp3",
                "temp_*.jpg",
                "temp_*.png",
                "downloads/*.part"
            ]
            
            import glob
            for pattern in temp_files:
                for file in glob.glob(pattern):
                    try:
                        os.remove(file)
                    except:
                        pass
            
            # إعادة تعيين المتابعين الكبار
            for bot_username in list(MESSAGE_COUNTERS.keys()):
                if bot_username not in SUB_BOTS:
                    del MESSAGE_COUNTERS[bot_username]
            
            print("🧹 تم تنظيف الذاكرة المؤقتة")
            
        except Exception as e:
            print(f"❌ خطأ في تنظيف الذاكرة: {str(e)}")


# أضف هذه الاستيرادات في الأعلى مع باقي الاستيرادات
import json
import random
import time
from datetime import datetime
import asyncio
import os

# تحديث GAME_POINTS بالألعاب الجديدة
GAME_POINTS.update({
    "war": {
        "win_reward": 1000,
        "lose_penalty": 500,
        "cooldown": 300,  # 5 دقائق بين كل حرب
        "max_war_duration": 300,  # 5 دقائق مدة الحرب
        "min_players": 2,
        "max_players": 10
    },
    "volleyball": {
        "win_reward": 800,
        "lose_penalty": 200,
        "cooldown": 180,
        "max_score": 25,
        "min_players_per_team": 1,
        "max_players_per_team": 3
    },
    "dates": {
        "min_bet": 50,
        "max_bet": 1000,
        "cooldown": 120,  # 2 دقيقة
        "types": [
            {"name": "تمر عجوة 🟤", "value": 100, "probability": 30},
            {"name": "تمر خلاص 🟠", "value": 200, "probability": 25},
            {"name": "تمر سكري 🟡", "value": 300, "probability": 20},
            {"name": "تمر مجدول 🟤", "value": 500, "probability": 15},
            {"name": "تمر سكري ممتاز 💎", "value": 1000, "probability": 5},
            {"name": "لا شيء 🌵", "value": 0, "probability": 5}
        ]
    },
    "islamic_treasure": {
        "min_bet": 100,
        "cooldown": 180,
        "treasures": [
            {"name": "عملة ذهبية إسلامية 🪙", "value": 200, "probability": 25},
            {"name": "مخطوطة قرآنية 📜", "value": 500, "probability": 20},
            {"name": "سجادة صلاة 🧎", "value": 300, "probability": 25},
            {"name": "تعويذة 🧿", "value": 150, "probability": 20},
            {"name": "كنز الخلافة 💎", "value": 1000, "probability": 5},
            {"name": "لا شيء 🏜️", "value": 0, "probability": 5}
        ]
    },
    "trade": {
        "min_bet": 200,
        "max_bet": 2000,
        "cooldown": 240,
        "markets": [
            {"name": "سوق الذهب 💰", "multiplier": 2.5, "probability": 20},
            {"name": "سوق البهارات 🌶️", "multiplier": 1.8, "probability": 25},
            {"name": "سوق القماش 👘", "multiplier": 1.5, "probability": 30},
            {"name": "سوق التمور 🌴", "multiplier": 1.2, "probability": 20},
            {"name": "خسارة 📉", "multiplier": 0.7, "probability": 5}
        ]
    },
    "charity": {
        "min_donation": 100,
        "blessings": [
            {"name": "بركة في الرزق 🌾", "multiplier": 1.5, "probability": 30},
            {"name": "زيادة في الصحة 🏥", "multiplier": 2.0, "probability": 20},
            {"name": "سعادة في البيت 🏠", "multiplier": 1.8, "probability": 25},
            {"name": "توفيق في العمل 💼", "multiplier": 1.3, "probability": 20},
            {"name": "أجر عظيم 🕌", "multiplier": 3.0, "probability": 5}
        ]
    },
    "hajj": {
        "cost": 1000,
        "cooldown": 600,
        "rewards": [
            {"name": "حج مبرور 🕋", "value": 2000, "probability": 30},
            {"name": "حج مقبول 🌟", "value": 1500, "probability": 40},
            {"name": "عمرة 🕌", "value": 800, "probability": 20},
            {"name": "ثواب الصدقة 💝", "value": 500, "probability": 10}
        ]
    },
    "bribe": {
        "win": 5421,
        "lose_police": -2000,
        "lose_report": -1000,
        "cooldown": 600  # 10 دقائق بين كل محاولة رشوة
    }
})


ACTIVE_WARS = {}
WAR_COOLDOWNS = {}
ACTIVE_VOLLEYBALL_MATCHES = {}
USER_TRAVELS = {}
BRIBE_STATS = {
    "total_bribes": 0,
    "total_success": 0,
    "total_failed": 0,
    "cooldowns": {},
    "statistics": {},
    "leaderboard": []
}



# قائمة الردود العشوائية للرشوة
BRIBE_RESPONSES = [
    # === أحداث الربح (قيم كبيرة) ===
    {
        "type": "treasure",
        "message": "🗺️ *وجدت كنزًا!* 🗺️\n\n⚓ خريطة قديمة قادتك للكنز\n➕ كنز قيمته {points} نقطة\n💎 الرصيد الجديد: {new_points}",
        "points_change": 10000,
        "emoji": "💎"
    },
    {
        "type": "real_estate",
        "message": "🏠 *بيع عقار* 🏠\n\n🔑 بعت شقة بربح جيد\n➕ ربح {points} نقطة\n💰 الرصيد الجديد: {new_points}",
        "points_change": 12000,
        "emoji": "🏠"
    },
    {
        "type": "crypto_win",
        "message": "🚀 *ربح في العملات!* 🚀\n\n💎 بيتكوين قفزت!\n➕ ربح {points} نقطة\n🌕 الرصيد الجديد: {new_points}",
        "points_change": 8000,
        "emoji": "🚀"
    },
    {
        "type": "lottery",
        "message": "🎰 *فوز باليانصيب!* 🎰\n\n🍀 تذكرة رابحة!\n➕ فزت بجائزة {points} نقطة\n🎉 الرصيد الجديد: {new_points}",
        "points_change": 15000,
        "emoji": "🎰"
    },
    {
        "type": "inheritance",
        "message": "👴 *ميراث مفاجئ* 👴\n\n📜 قريب ترك لك ميراثًا\n➕ ورثت {points} نقطة\n🕊️ الرصيد الجديد: {new_points}",
        "points_change": 9000,
        "emoji": "👴"
    },
    {
        "type": "business_success",
        "message": "🏪 *نجاح تجاري* 🏪\n\n🛍️ مشروعك الجديد ناجح\n➕ ربح {points} نقطة\n✅ الرصيد الجديد: {new_points}",
        "points_change": 7000,
        "emoji": "🏪"
    },
    {
        "type": "investment_success",
        "message": "📈 *استثمار ناجح!* 📈\n\n💹 الأسهم ارتفعت!\n➕ ربح {points} نقطة\n✅ الرصيد الجديد: {new_points}",
        "points_change": 6000,
        "emoji": "📈"
    },
    
    # === أحداث الربح (قيم متوسطة) ===
    {
        "type": "salary",
        "message": "💼 *راتب الشهر* 💼\n\n🏢 الشركة دفعت راتبك\n➕ رصيدك يزداد {points} نقطة\n📊 الرصيد الجديد: {new_points}",
        "points_change": 5000,
        "emoji": "💼"
    },
    {
        "type": "art_sale",
        "message": "🎨 *بيع لوحة فنية* 🎨\n\n🖼️ بيعت لوحتك بمبلغ جيد\n➕ ربح {points} نقطة\n🖌️ الرصيد الجديد: {new_points}",
        "points_change": 5500,
        "emoji": "🎨"
    },
    {
        "type": "stock_market",
        "message": "📊 *سوق الأوراق المالية* 📊\n\n📈 تحركات إيجابية في السوق\n➕ ربح {points} نقطة\n💹 الرصيد الجديد: {new_points}",
        "points_change": 4500,
        "emoji": "📊"
    },
    {
        "type": "casino_win",
        "message": "🎲 *ربح في الكازينو!* 🎲\n\n♠️ حظك سعيد في الروليت\n➕ ربحت {points} نقطة\n🍀 الرصيد الجديد: {new_points}",
        "points_change": 5000,
        "emoji": "🎲"
    },
    {
        "type": "insurance",
        "message": "🛡️ *تعويض تأمين* 🛡️\n\n📄 شركة التأمين دفعت تعويضًا\n➕ حصلت على {points} نقطة\n✅ الرصيد الجديد: {new_points}",
        "points_change": 4000,
        "emoji": "🛡️"
    },
    {
        "type": "bonus",
        "message": "⭐ *مكافأة عمل* ⭐\n\n👨‍💼 مديرك أعطاك مكافأة\n➕ حصلت على {points} نقطة\n🏆 الرصيد الجديد: {new_points}",
        "points_change": 3500,
        "emoji": "⭐"
    },
    
    # === أحداث الربح (قيم صغيرة) ===
    {
        "type": "money_found",
        "message": "💵 *عثرت على مال في الشارع!* 💵\n\n✨ حظك سعيد اليوم!\n➕ ربحت {points} نقطة\n💰 الرصيد الجديد: {new_points}",
        "points_change": 2000,
        "emoji": "💵"
    },
    {
        "type": "gift",
        "message": "🎁 *هدية من صديق* 🎁\n\n🤗 صديقك أرسل لك هدية\n➕ حصلت على {points} نقطة\n💝 الرصيد الجديد: {new_points}",
        "points_change": 1800,
        "emoji": "🎁"
    },
    {
        "type": "vintage_sale",
        "message": "🕰️ *بيع قطعة عتيقة* 🕰️\n\n🏺 بعت قطعة قديمة\n➕ ربح {points} نقطة\n⚱️ الرصيد الجديد: {new_points}",
        "points_change": 2500,
        "emoji": "🕰️"
    },
    {
        "type": "bet_won",
        "message": "🎯 *رهان رابح!* 🎯\n\n🏇 رهانك على الفوز كان صحيحًا\n➕ ربحت {points} نقطة\n✅ الرصيد الجديد: {new_points}",
        "points_change": 3000,
        "emoji": "🎯"
    },
    {
        "type": "freelance",
        "message": "💻 *عمل حر ناجح* 💻\n\n👨‍💻 أكملت مشروعًا لعميل\n➕ ربح {points} نقطة\n✅ الرصيد الجديد: {new_points}",
        "points_change": 3200,
        "emoji": "💻"
    },
    {
        "type": "wedding_gift",
        "message": "💒 *هدية زفاف* 💒\n\n👰 ضيوف الزفاف أهدوك\n➕ حصلت على {points} نقطة\n💝 الرصيد الجديد: {new_points}",
        "points_change": 2200,
        "emoji": "💒"
    },
    {
        "type": "bonus_work",
        "message": "👨‍🏭 *مكافأة عمل إضافي* 👨‍🏭\n\n⏰ ساعات إضافية دفعت ثمنها\n➕ ربح {points} نقطة\n💪 الرصيد الجديد: {new_points}",
        "points_change": 2800,
        "emoji": "👨‍🏭"
    },
    {
        "type": "reward",
        "message": "🏅 *مكافأة شرفية* 🏅\n\n⭐ تم تكريمك على مساعدتك\n➕ حصلت على {points} نقطة\n🎖️ الرصيد الجديد: {new_points}",
        "points_change": 2000,
        "emoji": "🏅"
    },
    {
        "type": "found_wallet",
        "message": "👛 *وجدت محفظة!* 👛\n\n🔍 عثرت على محفظة وأعدتها لصاحبها\n➕ مكافأة الشرف {points} نقطة\n👍 الرصيد الجديد: {new_points}",
        "points_change": 1500,
        "emoji": "👛"
    },
    {
        "type": "refund",
        "message": "💸 *استرداد أموال* 💸\n\n🛒 استرجعت ثمن منتج معيب\n➕ عاد لك {points} نقطة\n↩️ الرصيد الجديد: {new_points}",
        "points_change": 1700,
        "emoji": "💸"
    },
    {
        "type": "gift_returned",
        "message": "↪️ *هدية مُرجعة* ↪️\n\n🎁 أعدت لك هدية كانت مُرسلة\n➕ حصلت على {points} نقطة\n🔄 الرصيد الجديد: {new_points}",
        "points_change": 1200,
        "emoji": "↪️"
    },
    {
        "type": "found_cash",
        "message": "💶 *وجدت نقودًا!* 💶\n\n👀 وجدت مالًا تحت الأريكة\n➕ {points} نقطة حظ\n🍀 الرصيد الجديد: {new_points}",
        "points_change": 1000,
        "emoji": "💶"
    },
    
    # === أحداث الخسارة (قيم متوسطة - أقل من الربح) ===
    {
        "type": "fire",
        "message": "🔥 *حريق في المتجر* 🔥\n\n🏬 متجرك تعرض لحريق\n➖ خسائر {points} نقطة\n🚒 الرصيد: {new_points}",
        "points_change": -4000,
        "emoji": "🔥"
    },
    {
        "type": "divorce_cost",
        "message": "💔 *تكاليف طلاق* 💔\n\n⚖️ إجراءات الطلاق مكلفة\n➖ خصم {points} نقطة\n📄 الرصيد: {new_points}",
        "points_change": -3500,
        "emoji": "💔"
    },
    {
        "type": "lawsuit",
        "message": "⚖️ *دعوى قضائية* ⚖️\n\n📜 خسرت قضية في المحكمة\n➖ غرامة {points} نقطة\n👨‍⚖️ الرصيد: {new_points}",
        "points_change": -3000,
        "emoji": "⚖️"
    },
    {
        "type": "burglary",
        "message": "🏚️ *اقتحام منزلك!* 🏚️\n\n👤 لصوص اقتحموا منزلك\n➖ سرقوا {points} نقطة\n🔓 الرصيد: {new_points}",
        "points_change": -2500,
        "emoji": "🏚️"
    },
    {
        "type": "business_fail",
        "message": "📊 *فشل تجاري* 📊\n\n💼 مشروعك لم ينجح\n➖ خسارة {points} نقطة\n❌ الرصيد: {new_points}",
        "points_change": -2800,
        "emoji": "📊"
    },
    {
        "type": "crypto_loss",
        "message": "₿ *خسارة في العملات* ₿\n\n💻 العملات الرقمية انخفضت\n➖ خسارة {points} نقطة\n📉 الرصيد: {new_points}",
        "points_change": -3200,
        "emoji": "₿"
    },
    
    # === أحداث الخسارة (قيم صغيرة) ===
    {
        "type": "investment_fail",
        "message": "📉 *استثمار فاشل* 📉\n\n💸 الأسهم انهارت!\n➖ خسارة {points} نقطة\n😞 الرصيد: {new_points}",
        "points_change": -2000,
        "emoji": "📉"
    },
    {
        "type": "casino_loss",
        "message": "🎭 *خسارة في الكازينو* 🎭\n\n♣️ حاولت لكنك خسرت\n➖ خسارة {points} نقطة\n😔 الرصيد: {new_points}",
        "points_change": -2200,
        "emoji": "🎭"
    },
    {
        "type": "robbery",
        "message": "😱 *تمت سرقتك!* 😱\n\n🚶 كنت تمشي في مكان مظلم\n👤 سارق يهرب بمالك\n➖ خسرت {points} نقطة\n💔 الرصيد: {new_points}",
        "points_change": -1800,
        "emoji": "😱"
    },
    {
        "type": "scam",
        "message": "🎭 *تعرضت للنصب!* 🎭\n\n🦹 شخص نصاب احتال عليك\n➖ خسرت {points} نقطة\n🤡 الرصيد: {new_points}",
        "points_change": -1500,
        "emoji": "🦹"
    },
    {
        "type": "hospital",
        "message": "🏥 *مصروفات طبية* 🏥\n\n🤒 زيارتك للطبيب كلفتك\n➖ خصم {points} نقطة\n💊 الرصيد: {new_points}",
        "points_change": -1600,
        "emoji": "🏥"
    },
    {
        "type": "car_accident",
        "message": "🚗 *حادث سير* 🚗\n\n💥 تصادم بسيط مع سيارة\n➖ تكاليف إصلاح {points} نقطة\n🚨 الرصيد: {new_points}",
        "points_change": -1900,
        "emoji": "🚗"
    },
    {
        "type": "gambling_debt",
        "message": "💰 *دين مقامرة* 💰\n\n🎰 الدائنين يطالبون بديونهم\n➖ خصم {points} نقطة\n⚖️ الرصيد: {new_points}",
        "points_change": -1700,
        "emoji": "💰"
    },
    {
        "type": "tax",
        "message": "🏛️ *ضرائب مستحقة* 🏛️\n\n📄 الحكومة تطالبك بالضرائب\n➖ خصم {points} نقطة\n📋 الرصيد: {new_points}",
        "points_change": -1400,
        "emoji": "🏛️"
    },
    {
        "type": "rent",
        "message": "🏘️ *إيجار المنزل* 🏘️\n\n📅 موعد دفع الإيجار\n➖ خصم {points} نقطة\n🔑 الرصيد: {new_points}",
        "points_change": -1500,
        "emoji": "🏘️"
    },
    {
        "type": "inheritance_tax",
        "message": "🧾 *ضريبة ميراث* 🧾\n\n📑 الحكومة أخذت ضريبة\n➖ خصم {points} نقطة\n🏛️ الرصيد: {new_points}",
        "points_change": -2000,
        "emoji": "🧾"
    },
    {
        "type": "shopping_spree",
        "message": "🛍️ *نزهة تسوق* 🛍️\n\n💸 تسوق بتهور!\n➖ أنفقت {points} نقطة\n🎁 الرصيد: {new_points}",
        "points_change": -1800,
        "emoji": "🛍️"
    },
    {
        "type": "online_scam",
        "message": "🌐 *نصب إلكتروني* 🌐\n\n🖥️ موقع احتيالي نصب عليك\n➖ خسرت {points} نقطة\n🕸️ الرصيد: {new_points}",
        "points_change": -1600,
        "emoji": "🌐"
    },
    {
        "type": "lost_wallet",
        "message": "💼 *فقدت محفظتك!* 💼\n\n😫 أين تركتها؟\n➖ خسرت {points} نقطة\n🔍 الرصيد: {new_points}",
        "points_change": -1200,
        "emoji": "💼"
    },
    {
        "type": "bet_lost",
        "message": "💔 *رهان خاسر* 💔\n\n⚽ رهانك كان خاطئًا\n➖ خسارة {points} نقطة\n❌ الرصيد: {new_points}",
        "points_change": -1300,
        "emoji": "💔"
    },
    {
        "type": "police_fine",
        "message": "👮 *غرامة مرورية* 👮\n\n🚗 تجاوزت السرعة المسموحة\n📋 مخالفة جديدة\n➖ خصم {points} نقطة\n⚠️ الرصيد: {new_points}",
        "points_change": -800,
        "emoji": "🚓"
    },
    {
        "type": "charity",
        "message": "🤲 *تبرعت للجمعيات* 🤲\n\n❤️ تبرعت لمحتاجين\n➖ خصم {points} نقطة\n🕊️ الرصيد: {new_points}",
        "points_change": -1000,
        "emoji": "🤲"
    },
    {
        "type": "car_maintenance",
        "message": "🔧 *صيانة السيارة* 🔧\n\n🚗 إصلاحات غير متوقعة\n➖ كلفتك {points} نقطة\n🛠️ الرصيد: {new_points}",
        "points_change": -1100,
        "emoji": "🔧"
    },
    {
        "type": "lottery_scam",
        "message": "🎪 *يانصيب مزيف* 🎪\n\n🎰 يانصيب كان احتياليًا\n➖ خسرت {points} نقطة\n🃏 الرصيد: {new_points}",
        "points_change": -1400,
        "emoji": "🎪"
    },
    {
        "type": "bank_fee",
        "message": "🏦 *رسوم بنكية* 🏦\n\n💳 البنك خصم رسوم خدمة\n➖ خصم {points} نقطة\n📉 الرصيد: {new_points}",
        "points_change": -500,
        "emoji": "🏦"
    },
    {
        "type": "parking_ticket",
        "message": "🅿️ *مخالفة وقوف* 🅿️\n\n🚗 تركت سيارتك في مكان ممنوع\n➖ غرامة {points} نقطة\n📝 الرصيد: {new_points}",
        "points_change": -400,
        "emoji": "🅿️"
    }
]
# تخزين الحروب النشطة
ACTIVE_WARS = {}  # {war_id: war_data}
WAR_COOLDOWNS = {}  # {room: last_war_time}

# تخزين مباريات الكرة الطائرة النشطة
ACTIVE_VOLLEYBALL_MATCHES = {}

class WarGame:
    def __init__(self, starter_room, starter_bot, starter_user):
        self.id = f"war_{int(time.time())}"
        self.starter_room = starter_room
        self.starter_bot = starter_bot
        self.starter_user = starter_user
        self.participants = {
            starter_room: {
                "bot": starter_bot,
                "user": starter_user,
                "score": 0,
                "attacks": [],
                "defenses": []
            }
        }
        self.status = "waiting"  # waiting, active, finished
        self.start_time = time.time()
        self.winner = None
        self.messages_sent = 0
        
    def add_participant(self, room, bot, user):
        if room not in self.participants:
            self.participants[room] = {
                "bot": bot,
                "user": user,
                "score": 0,
                "attacks": [],
                "defenses": []
            }
            return True
        return False
    
    def is_room_participating(self, room):
        return room in self.participants
    
    def attack(self, attacker_room, target_room):
        if attacker_room in self.participants and target_room in self.participants:
            damage = random.randint(50, 150)
            self.participants[target_room]["score"] = max(0, self.participants[target_room]["score"] - damage)
            self.participants[attacker_room]["attacks"].append({
                "target": target_room,
                "damage": damage,
                "time": time.time()
            })
            return damage
        return 0
    
    def defend(self, defender_room):
        if defender_room in self.participants:
            defense = random.randint(20, 80)
            self.participants[defender_room]["score"] += defense
            self.participants[defender_room]["defenses"].append({
                "defense": defense,
                "time": time.time()
            })
            return defense
        return 0
    
    def check_winner(self):
        active_rooms = [room for room, data in self.participants.items() if data["score"] > 0]
        if len(active_rooms) == 1:
            return active_rooms[0]
        return None

class VolleyballMatch:
    def __init__(self, room1, bot1, user1):
        self.id = f"volley_{int(time.time())}"
        self.room1 = room1
        self.bot1 = bot1
        self.team1 = [user1]
        self.room2 = None
        self.bot2 = None
        self.team2 = []
        self.score1 = 0
        self.score2 = 0
        self.status = "waiting"  # waiting, playing, finished
        self.serve = 1  # 1 or 2
        self.rally_count = 0
        self.start_time = time.time()
        
    def join_team(self, room, bot, user):
        if not self.room2:
            self.room2 = room
            self.bot2 = bot
            self.team2 = [user]
            return True
        return False
    
    def add_player(self, room, user):
        if room == self.room1 and len(self.team1) < GAME_POINTS["volleyball"]["max_players_per_team"]:
            self.team1.append(user)
            return True
        elif room == self.room2 and len(self.team2) < GAME_POINTS["volleyball"]["max_players_per_team"]:
            self.team2.append(user)
            return True
        return False
    
    def play_rally(self):
        """محاكاة رالي"""
        self.rally_count += 1
        
        # احتمالية الفوز بالرالي
        team1_factor = len(self.team1)
        team2_factor = len(self.team2)
        
        total = team1_factor + team2_factor
        team1_chance = (team1_factor / total) * 100
        
        if random.randint(1, 100) <= team1_chance:
            self.score1 += 1
            winner = 1
        else:
            self.score2 += 1
            winner = 2
        
        # تغيير الإرسال
        self.serve = winner
        
        return winner

# -----------------------------------------------------------
# تعريف دوال معالجة الألعاب
# -----------------------------------------------------------

async def handle_war_game(ws, data, bot_username, is_silent):
    """لعبة الحرب بين الغرف"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # بدء حرب جديدة
    if msg == "حرب":
        # التحقق من التبريد
        if room in WAR_COOLDOWNS:
            last_war = WAR_COOLDOWNS[room]
            cooldown = GAME_POINTS["war"]["cooldown"]
            if time.time() - last_war < cooldown:
                remaining = int(cooldown - (time.time() - last_war))
                minutes = remaining // 60
                seconds = remaining % 60
                await send_group_msg(ws, room, 
                    f"⏳ هذه الغرفة لا يمكنها بدء حرب جديدة!\n"
                    f"⏰ يجب الانتظار {minutes} دقيقة و {seconds} ثانية"
                )
                return
        
        # التحقق إذا كانت هناك حرب نشطة في هذه الغرفة
        for war_id, war in ACTIVE_WARS.items():
            if war.is_room_participating(room):
                await send_group_msg(ws, room, 
                    f"⚠️ هذه الغرفة مشتركة بالفعل في حرب!\n"
                    f"🎮 استخدم `هجوم` أو `دفاع` للمشاركة"
                )
                return
        
        # إنشاء حرب جديدة
        new_war = WarGame(room, bot_username, frm)
        ACTIVE_WARS[new_war.id] = new_war
        WAR_COOLDOWNS[room] = time.time()
        
        # إرسال إعلان الحرب لجميع الغرف
        war_message = f"""
⚔️⚔️⚔️ *إعلان حرب بين الغرف* ⚔️⚔️⚔️

🏰 *المحارب الأول:*
🎖️ الغرفة: {room}
👤 القائد: @{frm}
🤖 البوت: @{bot_username}

🎯 *القواعد:*
• اكتب `انضم لحرب` للانضمام
• اكتب `هجوم @اسم_الغرفة` للهجوم
• اكتب `دفاع` للدفاع
• الحرب تنتهي بعد 5 دقائق
• الغرفة الأخيرة الباقية تفوز

💰 *الجوائز:*
• الفائز: +{GAME_POINTS['war']['win_reward']:,} نقطة
• الخاسر: -{GAME_POINTS['war']['lose_penalty']:,} نقطة

⏱️ *الوقت المتبقي للانضمام: 2 دقيقة*
        """
        
        # إرسال للغرفة المنشئة
        await send_group_msg(ws, room, war_message)
        
        # إرسال لباقي الغرف
        for sub_bot, bot_data in SUB_BOTS.items():
            if not bot_data.get('silent', False) and sub_bot != bot_username:
                for bot_room in bot_data['rooms']:
                    if bot_room != room:
                        try:
                            sub_ws = get_ws_for_bot(sub_bot)
                            if sub_ws:
                                await send_group_msg(sub_ws, bot_room,
                                    f"⚔️ *إعلان حرب جديد!* ⚔️\n\n"
                                    f"🏰 بدأت الحرب من غرفة: {room}\n"
                                    f"👤 القائد: @{frm}\n\n"
                                    f"🎯 للانضمام للحرب اكتب:\n"
                                    f"`انضم لحرب`"
                                )
                        except Exception as e:
                            print(f"خطأ في إرسال إعلان الحرب: {e}")
        
        # بدء العد التنازلي للانضمام
        asyncio.create_task(war_join_countdown(new_war.id))
        
        return
    
    # الانضمام للحرب
    elif msg == "انضم لحرب":
        # البحث عن حرب تنتظر مشاركين
        active_war = None
        for war_id, war in ACTIVE_WARS.items():
            if war.status == "waiting" and not war.is_room_participating(room):
                active_war = war
                break
        
        if not active_war:
            await send_group_msg(ws, room, "⚠️ لا توجد حرب مفتوحة للانضمام!")
            return
        
        # الانضمام للحرب
        if active_war.add_participant(room, bot_username, frm):
            await send_group_msg(ws, room,
                f"✅ *تم الانضمام للحرب!* ✅\n\n"
                f"🏰 الحروب النشطة: {len(active_war.participants)}\n"
                f"🎖️ الغرف المشاركة:\n" +
                "\n".join([f"• {r}" for r in active_war.participants.keys()]) + "\n\n"
                f"🎮 استخدم `هجوم @اسم_الغرفة` للهجوم\n"
                f"🛡️ استخدم `دفاع` للدفاع عن غرفتك"
            )
            
            # إرسال إشعار للجميع
            for participant_room, data in active_war.participants.items():
                if participant_room != room:
                    participant_ws = get_ws_for_bot(data["bot"])
                    if participant_ws:
                        await send_group_msg(participant_ws, participant_room,
                            f"🎖️ *انضمام جديد للحرب!*\n"
                            f"🏰 غرفة {room} انضمت للحرب\n"
                            f"👤 القائد: @{frm}\n"
                            f"📊 عدد المشاركين الآن: {len(active_war.participants)}"
                        )
        else:
            await send_group_msg(ws, room, "⚠️ هذه الغرفة مشتركة بالفعل في هذه الحرب!")
    
    # الهجوم على غرفة
    elif msg.startswith("هجوم "):
        # البحث عن الحرب النشطة لهذه الغرفة
        active_war = None
        for war_id, war in ACTIVE_WARS.items():
            if war.is_room_participating(room) and war.status == "active":
                active_war = war
                break
        
        if not active_war:
            await send_group_msg(ws, room, "⚠️ لا توجد حرب نشطة لهذه الغرفة!")
            return
        
        # استخراج اسم الغرفة المستهدفة
        try:
            target_room = msg.split(" ")[1].strip()
            if target_room.startswith("@"):
                target_room = target_room[1:]
            
            # التحقق من صحة الغرفة المستهدفة
            if not active_war.is_room_participating(target_room):
                await send_group_msg(ws, room, f"⚠️ الغرفة {target_room} غير مشتركة في هذه الحرب!")
                return
            
            if target_room == room:
                await send_group_msg(ws, room, "⚠️ لا يمكنك الهجوم على غرفتك نفسها!")
                return
            
            # تنفيذ الهجوم
            damage = active_war.attack(room, target_room)
            target_data = active_war.participants[target_room]
            attacker_data = active_war.participants[room]
            
            # رسالة للمهاجم
            attack_msg = f"""
🎯 *هجوم ناجح!* 🎯

🏹 المهاجم: غرفة {room}
🎯 الهدف: غرفة {target_room}
💥 الضرر: {damage} نقطة
❤️ صحة الهدف المتبقية: {target_data['score']}
🎖️ هجماتك: {len(attacker_data['attacks'])}
            """
            await send_group_msg(ws, room, attack_msg)
            
            # رسالة للمهاجَم عليه
            target_ws = get_ws_for_bot(target_data["bot"])
            if target_ws:
                await send_group_msg(target_ws, target_room,
                    f"💥 *تعرضت للهجوم!* 💥\n\n"
                    f"🏹 المهاجم: غرفة {room}\n"
                    f"💥 الضرر: {damage} نقطة\n"
                    f"❤️ صحتك المتبقية: {target_data['score']}\n"
                    f"🛡️ استخدم `دفاع` لتعزيز دفاعاتك!"
                )
            
            # إرسال إشعار للجميع
            for participant_room, data in active_war.participants.items():
                if participant_room not in [room, target_room]:
                    participant_ws = get_ws_for_bot(data["bot"])
                    if participant_ws:
                        await send_group_msg(participant_ws, participant_room,
                            f"⚔️ *تحديث الحرب:*\n"
                            f"🏹 غرفة {room} هاجمت غرفة {target_room}\n"
                            f"💥 الضرر: {damage} نقطة"
                        )
            
            # التحقق من وجود فائز
            winner = active_war.check_winner()
            if winner:
                await end_war(active_war, winner)
                
        except Exception as e:
            await send_group_msg(ws, room, "⚠️ استخدم: `هجوم @اسم_الغرفة`")
    
    # الدفاع
    elif msg == "دفاع":
        # البحث عن الحرب النشطة
        active_war = None
        for war_id, war in ACTIVE_WARS.items():
            if war.is_room_participating(room) and war.status == "active":
                active_war = war
                break
        
        if not active_war:
            await send_group_msg(ws, room, "⚠️ لا توجد حرب نشطة لهذه الغرفة!")
            return
        
        # تنفيذ الدفاع
        defense = active_war.defend(room)
        room_data = active_war.participants[room]
        
        await send_group_msg(ws, room,
            f"🛡️ *دفاع ناجح!* 🛡️\n\n"
            f"🏰 الغرفة: {room}\n"
            f"➕ الصحة المضافة: {defense} نقطة\n"
            f"❤️ صحتك الحالية: {room_data['score']}\n"
            f"🛡️ دفاعاتك: {len(room_data['defenses'])}"
        )
        
        # إرسال إشعار للجميع
        for participant_room, data in active_war.participants.items():
            if participant_room != room:
                participant_ws = get_ws_for_bot(data["bot"])
                if participant_ws:
                    await send_group_msg(participant_ws, participant_room,
                        f"🛡️ *تحديث الحرب:*\n"
                        f"🏰 غرفة {room} عززت دفاعاتها\n"
                        f"➕ الصحة المضافة: {defense} نقطة"
                    )
    
    # حالة الحرب
    elif msg == "حالة الحرب":
        # البحث عن الحرب النشطة
        active_war = None
        for war_id, war in ACTIVE_WARS.items():
            if war.is_room_participating(room):
                active_war = war
                break
        
        if not active_war:
            await send_group_msg(ws, room, "⚠️ لا توجد حرب نشطة لهذه الغرفة!")
            return
        
        # بناء تقرير الحالة
        elapsed = int(time.time() - active_war.start_time)
        remaining = max(0, GAME_POINTS["war"]["max_war_duration"] - elapsed)
        
        status_msg = f"""
⚔️ *تقرير حالة الحرب* ⚔️

📊 *الإحصائيات:*
• الحالة: {active_war.status}
• المدة: {elapsed // 60}:{elapsed % 60:02d}
• الوقت المتبقي: {remaining // 60}:{remaining % 60:02d}
• عدد الغرف: {len(active_war.participants)}

🏆 *ترتيب الغرف:*
"""
        
        # ترتيب الغرف حسب النقاط
        sorted_rooms = sorted(
            active_war.participants.items(),
            key=lambda x: x[1]["score"],
            reverse=True
        )
        
        for idx, (room_name, data) in enumerate(sorted_rooms, 1):
            medal = ""
            if idx == 1:
                medal = "🥇"
            elif idx == 2:
                medal = "🥈"
            elif idx == 3:
                medal = "🥉"
            else:
                medal = f"{idx}."
            
            status_msg += f"{medal} {room_name}: {data['score']} ❤️ | ⚔️ {len(data['attacks'])} | 🛡️ {len(data['defenses'])}\n"
        
        status_msg += f"\n🎮 *الأوامر:*\n• `هجوم @غرفة`\n• `دفاع`\n• `حالة الحرب`"
        
        await send_group_msg(ws, room, status_msg)

async def war_join_countdown(war_id):
    """العد التنازلي للانضمام للحرب"""
    await asyncio.sleep(120)  # 2 دقيقة للانضمام
    
    if war_id in ACTIVE_WARS:
        war = ACTIVE_WARS[war_id]
        
        if len(war.participants) < GAME_POINTS["war"]["min_players"]:
            # إلغاء الحرب لعدم وجود مشاركين كافيين
            for room, data in war.participants.items():
                ws = get_ws_for_bot(data["bot"])
                if ws:
                    await send_group_msg(ws, room,
                        f"❌ *تم إلغاء الحرب!* ❌\n\n"
                        f"📉 السبب: عدد المشاركين غير كافي\n"
                        f"👥 المطلوب: {GAME_POINTS['war']['min_players']} غرف\n"
                        f"👤 المتوفر: {len(war.participants)} غرف"
                    )
            del ACTIVE_WARS[war_id]
            return
        
        # بدء الحرب
        war.status = "active"
        
        # إعطاء نقاط بداية لكل غرفة
        starting_score = 1000
        for room, data in war.participants.items():
            data["score"] = starting_score
        
        # إرسال إعلان بدء الحرب للجميع
        for room, data in war.participants.items():
            ws = get_ws_for_bot(data["bot"])
            if ws:
                await send_group_msg(ws, room,
                    f"���️⚔️⚔️ *بدأت الحرب!* ⚔️⚔️⚔️\n\n"
                    f"🎖️ عدد الغرف: {len(war.participants)}\n"
                    f"❤️ الصحة الابتدائية: {starting_score}\n"
                    f"⏱️ المدة: 5 دقائق\n"
                    f"🏆 الفائز: آخر غرفة باقية\n\n"
                    f"🎮 *الأوامر:*\n"
                    f"• `هجوم @اسم_الغرفة`\n"
                    f"• `دفاع`\n"
                    f"• `حالة الحرب`\n\n"
                    f"💰 *الجائزة: {GAME_POINTS['war']['win_reward']:,} نقطة*"
                )
        
        # بدء مؤقت نهاية الحرب
        asyncio.create_task(war_timer(war_id))

async def war_timer(war_id):
    """مؤقت نهاية الحرب"""
    await asyncio.sleep(GAME_POINTS["war"]["max_war_duration"])
    
    if war_id in ACTIVE_WARS:
        war = ACTIVE_WARS[war_id]
        
        if war.status == "active":
            # تحديد الفائز (أعلى نقاط)
            winner = max(war.participants.items(), key=lambda x: x[1]["score"])[0]
            await end_war(war, winner)

async def end_war(war, winner_room):
    """إنهاء الحرب وإعلان الفائز"""
    war.status = "finished"
    war.winner = winner_room
    
    # تحديث النقاط
    for room, data in war.participants.items():
        if room == winner_room:
            update_user_points(data["user"], GAME_POINTS["war"]["win_reward"], "war")
        else:
            update_user_points(data["user"], -GAME_POINTS["war"]["lose_penalty"], "war")
    
    # إرسال النتائج للجميع
    for room, data in war.participants.items():
        ws = get_ws_for_bot(data["bot"])
        if ws:
            is_winner = room == winner_room
            
            result_msg = f"""
🏆🏆🏆 *انتهت الحرب!* 🏆🏆🏆

🎖️ *الفائز:* غرفة {winner_room}
👑 القائد: @{war.participants[winner_room]['user']}

📊 *نتيجتك:*
"""
            if is_winner:
                result_msg += f"✅ *أنت الفائز!*\n"
                result_msg += f"💰 الجائزة: +{GAME_POINTS['war']['win_reward']:,} نقطة\n"
            else:
                result_msg += f"❌ *أنت الخاسر!*\n"
                result_msg += f"💸 الخسارة: -{GAME_POINTS['war']['lose_penalty']:,} نقطة\n"
            
            result_msg += f"❤️ نقاطك النهائية: {data['score']}\n"
            result_msg += f"⚔️ هجماتك: {len(data['attacks'])}\n"
            result_msg += f"🛡️ دفاعاتك: {len(data['defenses'])}\n\n"
            
            # ترتيب النهائي
            result_msg += "🏅 *الترتيب النهائي:*\n"
            sorted_rooms = sorted(
                war.participants.items(),
                key=lambda x: x[1]["score"],
                reverse=True
            )
            
            for idx, (room_name, room_data) in enumerate(sorted_rooms, 1):
                medal = ""
                if idx == 1:
                    medal = "🥇"
                elif idx == 2:
                    medal = "🥈"
                elif idx == 3:
                    medal = "🥉"
                else:
                    medal = f"{idx}."
                
                result_msg += f"{medal} {room_name}: {room_data['score']} ❤️\n"
            
            await send_group_msg(ws, room, result_msg)
    
    # تنظيف
    if war.id in ACTIVE_WARS:
        del ACTIVE_WARS[war.id]







# -----------------------------------------------------------
# لعبة الكرة الطائرة
# -----------------------------------------------------------

async def handle_volleyball_game(ws, data, bot_username, is_silent):
    """لعبة الكرة الطائرة بين الغرف"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # بدء مباراة
    if msg == "كرة طائرة":
        # التحقق من عدم وجود مباراة نشطة للغرفة
        for match_id, match in ACTIVE_VOLLEYBALL_MATCHES.items():
            if match.room1 == room or match.room2 == room:
                await send_group_msg(ws, room, "⚠️ هذه الغرفة مشتركة في مباراة نشطة!")
                return
        
        # إنشاء مباراة جديدة
        new_match = VolleyballMatch(room, bot_username, frm)
        ACTIVE_VOLLEYBALL_MATCHES[new_match.id] = new_match
        
        await send_group_msg(ws, room,
            f"🏐 *تحدي كرة طائرة* 🏐\n\n"
            f"🎖️ الفريق 1: غرفة {room}\n"
            f"👤 القائد: @{frm}\n\n"
            f"📊 *القواعد:*\n"
            f"• أول فريق يصل {GAME_POINTS['volleyball']['max_score']} نقطة يفوز\n"
            f"• كل فريق يمكن أن يضم حتى {GAME_POINTS['volleyball']['max_players_per_team']} لاعبين\n"
            f"• اكتب `انضم لفريق` للانضمام لفريقك\n\n"
            f"🏆 *الجوائز:*\n"
            f"• الفائز: +{GAME_POINTS['volleyball']['win_reward']:,} نقطة\n"
            f"• الخاسر: -{GAME_POINTS['volleyball']['lose_penalty']:,} نقطة\n\n"
            f"⏱️ الانتظار: 2 دقيقة للعثور على منافس"
        )
        
        # إرسال إشعار للغرف الأخرى
        for sub_bot, bot_data in SUB_BOTS.items():
            if not bot_data.get('silent', False) and sub_bot != bot_username:
                for bot_room in bot_data['rooms']:
                    if bot_room != room:
                        try:
                            sub_ws = get_ws_for_bot(sub_bot)
                            if sub_ws:
                                await send_group_msg(sub_ws, bot_room,
                                    f"🏐 *تحدي كرة طائرة جديد!* 🏐\n\n"
                                    f"🎖️ الفريق 1: غرفة {room}\n"
                                    f"👤 القائد: @{frm}\n\n"
                                    f"🎯 للانضمام كفريق منافس:\n"
                                    f"اكتب `تحدى {room}`"
                                )
                        except Exception as e:
                            print(f"خطأ في إرسال إعلان الكرة الطائرة: {e}")
        
        # بدء العد التنازلي
        asyncio.create_task(volleyball_match_countdown(new_match.id))
        
        return
    
    # الانضمام كمنافس
    elif msg.startswith("تحدى "):
        try:
            target_room = msg.split(" ")[1].strip()
            
            # البحث عن المباراة
            target_match = None
            for match_id, match in ACTIVE_VOLLEYBALL_MATCHES.items():
                if match.room1 == target_room and match.status == "waiting":
                    target_match = match
                    break
            
            if not target_match:
                await send_group_msg(ws, room, "⚠️ هذه المباراة غير موجودة أو بدأت بالفعل!")
                return
            
            # الانضمام كفريق 2
            if target_match.join_team(room, bot_username, frm):
                await send_group_msg(ws, room,
                    f"✅ *تم الانضمام للتحدي!* ✅\n\n"
                    f"🎖️ الفريق 1: غرفة {target_match.room1}\n"
                    f"🎖️ الفريق 2: غرفة {room} (أنت)\n"
                    f"👤 قائد فريقك: @{frm}\n\n"
                    f"🏐 المباراة ستبدأ خلال 30 ثانية!\n"
                    f"📝 استخدم `انضم لفريق` لإضافة لاعبين"
                )
                
                # إشعار للفريق 1
                team1_ws = get_ws_for_bot(target_match.bot1)
                if team1_ws:
                    await send_group_msg(team1_ws, target_match.room1,
                        f"🎉 *وجدت منافس!* 🎉\n\n"
                        f"🎖️ الفريق 2: غرفة {room}\n"
                        f"👤 القائد: @{frm}\n\n"
                        f"🏐 المباراة ستبدأ خلال 30 ثانية!\n"
                        f"📝 استخدم `انضم لفريق` لإضافة لاعبين"
                    )
                
                # بدء المباراة بعد 30 ثانية
                asyncio.create_task(start_volleyball_match(target_match.id))
                
            else:
                await send_group_msg(ws, room, "⚠️ هذه المباراة مكتملة بالفعل!")
                
        except Exception as e:
            await send_group_msg(ws, room, "⚠️ استخدم: `تحدى @اسم_الغرفة`")
    
    # الانضمام لفريق
    elif msg == "انضم لفريق":
        # البحث عن المباراة
        user_match = None
        for match_id, match in ACTIVE_VOLLEYBALL_MATCHES.items():
            if (match.room1 == room or match.room2 == room) and match.status == "waiting":
                user_match = match
                break
        
        if not user_match:
            await send_group_msg(ws, room, "⚠️ لا توجد مباراة قيد الانتظار لهذه الغرفة!")
            return
        
        # إضافة اللاعب
        if user_match.add_player(room, frm):
            team = 1 if room == user_match.room1 else 2
            team_size = len(user_match.team1) if team == 1 else len(user_match.team2)
            
            await send_group_msg(ws, room,
                f"✅ *انضممت للفريق!* ✅\n\n"
                f"🏐 الفريق: {team}\n"
                f"👥 عدد اللاعبين: {team_size}/{GAME_POINTS['volleyball']['max_players_per_team']}\n"
                f"🎖️ اللاعبين: " + ", ".join([f"@{p}" for p in (user_match.team1 if team == 1 else user_match.team2)])
            )
            
            # إشعار للفريق الآخر
            other_room = user_match.room2 if room == user_match.room1 else user_match.room1
            other_bot = user_match.bot2 if room == user_match.room1 else user_match.bot1
            other_ws = get_ws_for_bot(other_bot)
            
            if other_ws:
                await send_group_msg(other_ws, other_room,
                    f"📢 *تحديث الفريق المنافس:*\n"
                    f"👤 @{frm} انضم لفريق غرفة {room}\n"
                    f"👥 عدد اللاعبين الآن: {team_size}"
                )
        else:
            await send_group_msg(ws, room, "⚠️ الفريق مكتمل بالفعل!")
    
    # لعب رالي
    elif msg == "ارسل" and room in [match.room1 for match in ACTIVE_VOLLEYBALL_MATCHES.values()] + [match.room2 for match in ACTIVE_VOLLEYBALL_MATCHES.values()]:
        # البحث عن المباراة
        user_match = None
        for match_id, match in ACTIVE_VOLLEYBALL_MATCHES.items():
            if (match.room1 == room or match.room2 == room) and match.status == "playing":
                user_match = match
                break
        
        if not user_match:
            await send_group_msg(ws, room, "⚠️ لا توجد مباراة نشطة!")
            return
        
        # التحقق من أن الغرفة هي التي عليها الإرسال
        serving_team = user_match.serve
        serving_room = user_match.room1 if serving_team == 1 else user_match.room2
        
        if room != serving_room:
            await send_group_msg(ws, room, f"⏳ ليس دورك للإرسال! دور غرفة {serving_room}")
            return
        
        # لعب الرالي
        winner = user_match.play_rally()
        
        # إرسال نتيجة الرالي
        rally_msg = f"🏐 *الرالي {user_match.rally_count}* 🏐\n\n"
        rally_msg += f"🎾 الإرسال: غرفة {serving_room}\n"
        rally_msg += f"🏆 الفائز بالرالي: غرفة {user_match.room1 if winner == 1 else user_match.room2}\n\n"
        rally_msg += f"📊 النتيجة:\n"
        rally_msg += f"• غرفة {user_match.room1}: {user_match.score1} نقطة\n"
        rally_msg += f"• غرفة {user_match.room2}: {user_match.score2} نقطة\n\n"
        rally_msg += f"🎾 الإرسال القادم: غرفة {user_match.room1 if user_match.serve == 1 else user_match.room2}"
        
        # إرسال للفريقين
        for match_room, match_bot in [(user_match.room1, user_match.bot1), (user_match.room2, user_match.bot2)]:
            ws_match = get_ws_for_bot(match_bot)
            if ws_match:
                await send_group_msg(ws_match, match_room, rally_msg)
        
        # التحقق من وجود فائز
        if user_match.score1 >= GAME_POINTS["volleyball"]["max_score"] or user_match.score2 >= GAME_POINTS["volleyball"]["max_score"]:
            winner_room = user_match.room1 if user_match.score1 > user_match.score2 else user_match.room2
            await end_volleyball_match(user_match, winner_room)

async def volleyball_match_countdown(match_id):
    """العد التنازلي لبدء مباراة الكرة الطائرة"""
    await asyncio.sleep(120)  # 2 دقيقة
    
    if match_id in ACTIVE_VOLLEYBALL_MATCHES:
        match = ACTIVE_VOLLEYBALL_MATCHES[match_id]
        
        if not match.room2:
            # إلغاء المباراة لعدم وجود منافس
            team1_ws = get_ws_for_bot(match.bot1)
            if team1_ws:
                await send_group_msg(team1_ws, match.room1,
                    f"❌ *تم إلغاء التحدي!* ❌\n\n"
                    f"📉 لم يعثر على منافس خلال 2 دقيقة\n"
                    f"💎 حاول مرة أخرى لاحقاً!"
                )
            del ACTIVE_VOLLEYBALL_MATCHES[match_id]

async def start_volleyball_match(match_id):
    """بدء مباراة الكرة الطائرة"""
    await asyncio.sleep(30)
    
    if match_id in ACTIVE_VOLLEYBALL_MATCHES:
        match = ACTIVE_VOLLEYBALL_MATCHES[match_id]
        match.status = "playing"
        
        # إرسال إعلان البداية
        start_msg = f"""
🏐🏐🏐 *بدأت المباراة!* 🏐🏐🏐

🎖️ *الفريق 1:* غرفة {match.room1}
👥 اللاعبين: {len(match.team1)} لاعب
👤 القائد: @{match.team1[0]}

🎖️ *الفريق 2:* غرفة {match.room2}
👥 اللاعبين: {len(match.team2)} لاعب
👤 القائد: @{match.team2[0]}

📊 *القواعد:*
• أول فريق يصل {GAME_POINTS['volleyball']['max_score']} نقطة يفوز
• الإرسال الأول: غرفة {match.room1 if match.serve == 1 else match.room2}
• اكتب `ارسل` عندما يكون دورك للإرسال

💰 *الجوائز:*
• الفائز: +{GAME_POINTS['volleyball']['win_reward']:,} نقطة
• الخاسر: -{GAME_POINTS['volleyball']['lose_penalty']:,} نقطة
"""
        
        # إرسال للفريقين
        for match_room, match_bot in [(match.room1, match.bot1), (match.room2, match.bot2)]:
            ws_match = get_ws_for_bot(match_bot)
            if ws_match:
                await send_group_msg(ws_match, match_room, start_msg)

async def end_volleyball_match(match, winner_room):
    """إنهاء مباراة الكرة الطائرة"""
    match.status = "finished"
    
    # تحديد الخاسر
    loser_room = match.room2 if winner_room == match.room1 else match.room1
    
    # تحديث النقاط
    for room, bot, team in [(match.room1, match.bot1, match.team1), (match.room2, match.bot2, match.team2)]:
        for player in team:
            if room == winner_room:
                update_user_points(player, GAME_POINTS["volleyball"]["win_reward"], "volleyball")
            else:
                update_user_points(player, -GAME_POINTS["volleyball"]["lose_penalty"], "volleyball")
    
    # إرسال النتائج
    result_msg = f"""
🏆🏆🏆 *انتهت المباراة!* 🏆🏆🏆

🎖️ *الفائز:* غرفة {winner_room}
📊 النتيجة: {match.score1 if winner_room == match.room1 else match.score2} - {match.score2 if winner_room == match.room1 else match.score1}

📈 *إحصائيات المباراة:*
• عدد الراليات: {match.rally_count}
• مدة المباراة: {int(time.time() - match.start_time)} ثانية

💰 *النتيجة:*
• فريق {winner_room}: +{GAME_POINTS['volleyball']['win_reward']:,} نقطة لكل لاعب
• فريق {loser_room}: -{GAME_POINTS['volleyball']['lose_penalty']:,} نقطة لكل لاعب
"""
    
    # إرسال للفريقين
    for match_room, match_bot in [(match.room1, match.bot1), (match.room2, match.bot2)]:
        ws_match = get_ws_for_bot(match_bot)
        if ws_match:
            await send_group_msg(ws_match, match_room, result_msg)
    
    # تنظيف
    if match.id in ACTIVE_VOLLEYBALL_MATCHES:
        del ACTIVE_VOLLEYBALL_MATCHES[match.id]

# -----------------------------------------------------------
# لعبة التمر
# -----------------------------------------------------------

async def handle_dates_game(ws, data, bot_username, is_silent):
    """لعبة التمر"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # بدء اللعبة
    if msg == "تمر":
        await send_group_msg(ws, room,
            "🌴 *لعبة جني التمر* 🌴\n\n"
            "💰 *كيف تلعب:*\n"
            "اكتب `احصد تمر` أو `احصد [المبلغ]`\n"
            "مثال: `احصد 200`\n\n"
            "📦 *أنواع التمر:*\n"
            "• تمر عجوة 🟤: 100 نقطة\n"
            "• تمر خلاص 🟠: 200 نقطة\n"
            "• تمر سكري 🟡: 300 نقطة\n"
            "• تمر مجدول 🟤: 500 نقطة\n"
            "• تمر سكري ممتاز 💎: 1000 نقطة\n\n"
            "⚖️ *الشروط:*\n"
            f"• الحد الأدنى: {GAME_POINTS['dates']['min_bet']:,} نقطة\n"
            f"• الحد الأقصى: {GAME_POINTS['dates']['max_bet']:,} نقطة\n"
            f"• وقت الانتظار: {GAME_POINTS['dates']['cooldown']//60} دقيقة"
        )
        return
    
    # الحصاد
    elif msg.startswith("احصد "):
        try:
            parts = msg.split(" ", 1)
            if len(parts) == 1:
                bet_amount = GAME_POINTS["dates"]["min_bet"]
            else:
                bet_amount = int(parts[1].strip())
            
            current_points = get_user_points(frm)
            
            # التحقق من الحد الأدنى
            if bet_amount < GAME_POINTS["dates"]["min_bet"]:
                await send_group_msg(ws, room,
                    f"⚠️ الحد الأدنى للحصاد هو {GAME_POINTS['dates']['min_bet']:,} نقطة"
                )
                return
            
            # التحقق من الحد الأقصى
            if bet_amount > GAME_POINTS["dates"]["max_bet"]:
                await send_group_msg(ws, room,
                    f"⚠️ الحد الأقصى للحصاد هو {GAME_POINTS['dates']['max_bet']:,} نقطة"
                )
                return
            
            # التحقق من الرصيد
            if current_points < bet_amount:
                await send_group_msg(ws, room,
                    f"💸 رصيدك غير كافي!\n"
                    f"رصيدك: {current_points:,}\n"
                    f"المطلوب: {bet_amount:,}"
                )
                return
            
            # التحقق من التبريد
            can_play, remaining = check_cooldown(frm, "dates")
            if not can_play:
                minutes = remaining // 60
                seconds = remaining % 60
                await send_group_msg(ws, room,
                    f"⏳ يجب الانتظار {minutes} دقيقة و {seconds} ثانية"
                )
                return
            
            # خصم المبلغ
            update_user_points(frm, -bet_amount, "dates")
            
            # إرسال رسالة بدء الحصاد
            await send_group_msg(ws, room,
                f"🌴 @{frm} يبدأ حصاد التمر...\n"
                f"🌳 يتسلق النخلة..."
            )
            
            await asyncio.sleep(1)
            await send_group_msg(ws, room, "🍃 يجمع التمر من الأغصان...")
            await asyncio.sleep(1)
            
            # تحديد النوع
            total_probability = sum(date["probability"] for date in GAME_POINTS["dates"]["types"])
            random_value = random.uniform(0, total_probability)
            
            cumulative = 0
            harvested_date = None
            
            for date in GAME_POINTS["dates"]["types"]:
                cumulative += date["probability"]
                if random_value <= cumulative:
                    harvested_date = date
                    break
            
            if not harvested_date:
                harvested_date = GAME_POINTS["dates"]["types"][-1]
            
            # حساب المكسب
            points_change = harvested_date["value"]
            if points_change > 0:
                update_user_points(frm, points_change, "dates")
            
            # تحديث التبريد
            update_cooldown(frm, "dates")
            
            # الحصول على الرصيد الجديد
            new_points = get_user_points(frm)
            
            # إرسال النتيجة
            if points_change > 0:
                net_gain = points_change - bet_amount
                result_msg = (
                    f"🌴 *تم الحصاد!* 🌴\n\n"
                    f"📦 نوع التمر: {harvested_date['name']}\n"
                    f"💰 قيمته: {harvested_date['value']:,} نقطة\n"
                    f"💸 تكلفة الحصاد: {bet_amount:,} نقطة\n"
                )
                
                if net_gain > 0:
                    result_msg += f"📈 صافي الربح: +{net_gain:,} نقطة\n"
                elif net_gain < 0:
                    result_msg += f"📉 صافي الخسارة: {net_gain:,} نقطة\n"
                else:
                    result_msg += f"⚖️ لم تربح ولم تخسر\n"
                
                result_msg += f"💵 الرصيد الجديد: {new_points:,}\n\n"
                
                if harvested_date["name"] == "تمر سكري ممتاز 💎":
                    result_msg += "🎉 تمر ممتاز! حظك رائع اليوم! 🌟"
                elif "مجدول" in harvested_date["name"]:
                    result_msg += "✨ تمر مجدول! جودة عالية! 👍"
                elif "سكري" in harvested_date["name"]:
                    result_msg += "😋 تمر سكري لذيذ! أحسنت!"
                elif "خلاص" in harvested_date["name"]:
                    result_msg += "👌 تمر خلاص جيد! استمر!"
                else:
                    result_msg += "😊 تمر عادي، لكنه مفيد!"
            
            else:
                result_msg = (
                    f"🌴 *تم الحصاد!* 🌴\n\n"
                    f"😞 لم تجد تمراً هذه المرة\n"
                    f"💸 خسرت: {bet_amount:,} نقطة\n"
                    f"💵 الرصيد الجديد: {new_points:,}\n\n"
                    f"💪 حاول مرة أخرى! قد تجد تمراً ممتازاً في المرة القادمة!"
                )
            
            await send_group_msg(ws, room, result_msg)
            
        except ValueError:
            await send_group_msg(ws, room,
                "⚠️ الرجاء إدخال مبلغ صحيح\n"
                "مثال: `احصد 200` أو `احصد تمر`"
            )
        except Exception as e:
            await send_group_msg(ws, room, f"❌ حدث خطأ: {str(e)}")

# -----------------------------------------------------------
# لعبة الرشوة
# -----------------------------------------------------------

def load_bribe_data():
    """تحميل بيانات لعبة الرشوة"""
    try:
        if os.path.exists(BRIBE_DATA_FILE):
            with open(BRIBE_DATA_FILE, 'r', encoding='utf-8') as f:
                return json.load(f)
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات الرشوة: {e}")
    return {
        "cooldowns": {},
        "statistics": {},
        "total_bribes": 0,
        "total_success": 0,
        "total_failed": 0
    }

def save_bribe_data(bribe_data):
    """حفظ بيانات لعبة الرشوة"""
    try:
        with open(BRIBE_DATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(bribe_data, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات الرشوة: {e}")

def check_bribe_cooldown(username):
    """التحقق من الوقت بين محاولات الرشوة"""
    bribe_data = load_bribe_data()
    cooldowns = bribe_data.get("cooldowns", {})
    
    if username in cooldowns:
        last_time = cooldowns[username]
        cooldown_time = GAME_POINTS["bribe"]["cooldown"]
        current_time = time.time()
        
        if current_time - last_time < cooldown_time:
            remaining = int(cooldown_time - (current_time - last_time))
            return False, remaining
    
    return True, 0

def update_bribe_cooldown(username):
    """تحديث وقت آخر رشوة للمستخدم"""
    bribe_data = load_bribe_data()
    
    if "cooldowns" not in bribe_data:
        bribe_data["cooldowns"] = {}
    
    bribe_data["cooldowns"][username] = time.time()
    save_bribe_data(bribe_data)

def update_bribe_statistics(username, result_type, points_change):
    """تحديث إحصائيات الرشوة"""
    bribe_data = load_bribe_data()
    
    # تحديث الإحصائيات العامة
    bribe_data["total_bribes"] = bribe_data.get("total_bribes", 0) + 1
    
    if result_type == "success":
        bribe_data["total_success"] = bribe_data.get("total_success", 0) + 1
    else:
        bribe_data["total_failed"] = bribe_data.get("total_failed", 0) + 1
    
    # تحديث إحصائيات المستخدم
    if "statistics" not in bribe_data:
        bribe_data["statistics"] = {}
    
    if username not in bribe_data["statistics"]:
        bribe_data["statistics"][username] = {
            "total_attempts": 0,
            "successful": 0,
            "failed": 0,
            "total_points": 0,
            "last_attempt": None
        }
    
    user_stats = bribe_data["statistics"][username]
    user_stats["total_attempts"] += 1
    
    if result_type == "success":
        user_stats["successful"] += 1
        user_stats["total_points"] += points_change
    else:
        user_stats["failed"] += 1
        user_stats["total_points"] += points_change  # ستكون سالبة
    
    user_stats["last_attempt"] = datetime.now().isoformat()
    
    save_bribe_data(bribe_data)
    return user_stats

def get_bribe_leaderboard(limit=5, offset=0):
    """الحصول على قائمة المتصدرين في لعبة الرشوة"""
    bribe_data = load_bribe_data()
    statistics = bribe_data.get("statistics", {})
    
    # تصفية المستخدمين الذين لديهم محاولات
    users_with_attempts = [
        (username, stats) 
        for username, stats in statistics.items() 
        if stats.get("total_attempts", 0) > 0
    ]
    
    # ترتيب حسب إجمالي النقاط
    sorted_users = sorted(
        users_with_attempts,
        key=lambda x: x[1].get("total_points", 0),
        reverse=True
    )
    
    # تطبيق الحد والإزاحة
    start_idx = offset
    end_idx = min(start_idx + limit, len(sorted_users))
    
    leaderboard = []
    for idx, (username, stats) in enumerate(sorted_users[start_idx:end_idx], start=start_idx + 1):
        leaderboard.append({
            "rank": idx,
            "username": username,
            "total_points": stats.get("total_points", 0),
            "successful": stats.get("successful", 0),
            "failed": stats.get("failed", 0),
            "total_attempts": stats.get("total_attempts", 0),
            "success_rate": round((stats.get("successful", 0) / stats.get("total_attempts", 1)) * 100, 1)
        })
    
    has_more = end_idx < len(sorted_users)
    
    return leaderboard, has_more

async def handle_bribe_game(ws, data, bot_username, is_silent):
    """معالجة لعبة الرشوة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمر الرشوة
    if msg == "رشوه" or msg == "رشوة":
        # التحقق من التبريد
        can_play, remaining = check_bribe_cooldown(frm)
        
        if not can_play:
            minutes = remaining // 60
            seconds = remaining % 60
            
            await send_group_msg(ws, room, 
                f"⏳ @{frm} يجب الانتظار قبل محاولة رشوة أخرى!\n"
                f"⏰ الوقت المتبقي: {minutes} دقيقة و {seconds} ثانية\n"
                f"⏳ يمكنك المحاولة مرة أخرى بعد انتهاء الوقت"
            )
            return
        
        # اختيار نتيجة عشوائية
        response = random.choice(BRIBE_RESPONSES)
        
        # تحديث النقاط
        points_change = response["points_change"]
        new_points = update_user_points(frm, points_change, "bribe")
        
        # تحديث التبريد
        update_bribe_cooldown(frm)
        
        # تحديث الإحصائيات
        stats = update_bribe_statistics(frm, response["type"], points_change)
        
        # إرسال النتيجة
        message = response["message"].format(
            points=abs(points_change),
            new_points=new_points
        )
        
        # إضافة إيموجي
        message = f"{response['emoji']} {message}"
        
        # إضافة بعض التفاصيل الإضافية
        success_rate = stats.get("successful", 0) / max(stats.get("total_attempts", 1), 1) * 100
        message += f"\n\n📊 إحصائياتك:\n"
        message += f"• المحاولات: {stats.get('total_attempts', 0)}\n"
        message += f"• الناجحة: {stats.get('successful', 0)}\n"
        message += f"• نسبة النجاح: {success_rate:.1f}%\n"
        message += f"• إجمالي النقاط: {stats.get('total_points', 0)}"
        
        await send_group_msg(ws, room, message)
        
        # إرسال رسالة خاصة بالتأكيد
        await send_pvt_msg(ws, frm, 
            f"🎮 *لعبة الرشوة*\n\n"
            f"📊 نتيجة محاولتك:\n"
            f"• النوع: {response['type']}\n"
            f"• التغيير: {'+' if points_change > 0 else ''}{points_change} نقطة\n"
            f"• الرصيد الجديد: {new_points}\n\n"
            f"⏰ يمكنك المحاولة مرة أخرى بعد {GAME_POINTS['bribe']['cooldown']//60} دقائق"
        )
    
    # عرض النقاط
    elif msg == "نقاطي":
        stats = get_user_stats(frm)
        if not stats:
            await send_group_msg(ws, room, f"@{frm} ليس لديك نقاط مسجلة بعد!")
            return
        
        # الحصول على إحصائيات الرشوة
        bribe_data = load_bribe_data()
        bribe_stats = bribe_data.get("statistics", {}).get(frm, {})
        
        response = f"""
💰 *رصيدك من النقاط* 💰
━━━━━━━━━━━━━━━━━━
📊 النقاط الحالية: {stats.get('points', 0):,}
        """
        
        if bribe_stats:
            success_rate = (bribe_stats.get('successful', 0) / max(bribe_stats.get('total_attempts', 1), 1)) * 100
            response += f"""
━━━━━━━━━━━━━━━━━━
🎮 *إحصائيات الرشوة*:
├─ المحاولات: {bribe_stats.get('total_attempts', 0)}
├─ الناجحة: {bribe_stats.get('successful', 0)}
├─ الفاشلة: {bribe_stats.get('failed', 0)}
├─ نسبة النجاح: {success_rate:.1f}%
└─ إجمالي النقاط: {bribe_stats.get('total_points', 0):,}
            """
        
        response += f"""
━━━━━━━━━━━━━━━━━━
💡 *أوامر لعبة الرشوة*:
├─ `رشوة` - محاولة رشوة
├─ `نقاطي` - عرض رصيدك
├─ `توب` - قائمة المتصدرين
└─ `احصائيات الرشوة` - إحصائيات اللعبة
        """
        
        await send_group_msg(ws, room, response)
    
    # عرض قائمة المتصدرين
    elif msg == "توب":
        leaderboard, has_more = get_bribe_leaderboard(limit=5, offset=0)
        
        if not leaderboard:
            await send_group_msg(ws, room, "🏆 لا توجد نتائج في لوحة الصدارة بعد!")
            return
        
        # بناء رسالة الصدارة
        leaderboard_msg = "🏆 *أفضل 5 في لعبة الرشوة* 🏆\n"
        leaderboard_msg += "━━━━━━━━━━━━━━━━━━\n"
        
        for entry in leaderboard:
            medal = ""
            if entry["rank"] == 1:
                medal = "🥇"
            elif entry["rank"] == 2:
                medal = "🥈"
            elif entry["rank"] == 3:
                medal = "🥉"
            else:
                medal = f"{entry['rank']}."
            
            leaderboard_msg += f"{medal} @{entry['username']}\n"
            leaderboard_msg += f"   💰 {entry['total_points']:,} نقطة"
            leaderboard_msg += f" | ✅ {entry['successful']} نجاح"
            leaderboard_msg += f" | 📊 {entry['success_rate']}%\n\n"
        
        # إضافة إجمالي الإحصائيات
        bribe_data = load_bribe_data()
        total_bribes = bribe_data.get("total_bribes", 0)
        total_success = bribe_data.get("total_success", 0)
        
        if total_bribes > 0:
            success_rate = (total_success / total_bribes) * 100
            leaderboard_msg += f"📈 *إحصائيات اللعبة*:\n"
            leaderboard_msg += f"• إجمالي المحاولات: {total_bribes:,}\n"
            leaderboard_msg += f"• المحاولات الناجحة: {total_success:,}\n"
            leaderboard_msg += f"• نسبة النجاح: {success_rate:.1f}%\n"
        
        if has_more:
            leaderboard_msg += f"\n📄 لإظهار المزيد، ارسل `nx`"
        
        await send_group_msg(ws, room, leaderboard_msg)
    
    # عرض المزيد من المتصدرين
    elif msg == "nx":
        # الحصول على الصفحة الحالية من ذاكرة التخزين المؤقت
        if room not in USER_LISTS_CACHE:
            await send_group_msg(ws, room, "⚠️ استخدم `توب` أولاً!")
            return
        
        cache_data = USER_LISTS_CACHE[room].get(bot_username, {})
        
        if "leaderboard_page" not in cache_data:
            await send_group_msg(ws, room, "⚠️ استخدم `توب` أولاً!")
            return
        
        current_page = cache_data["leaderboard_page"]
        offset = current_page * 5
        
        leaderboard, has_more = get_bribe_leaderboard(limit=5, offset=offset)
        
        if not leaderboard:
            await send_group_msg(ws, room, "🏁 انتهت قائمة المتصدرين!")
            return
        
        # تحديث الصفحة في الذاكرة
        USER_LISTS_CACHE[room][bot_username]["leaderboard_page"] = current_page + 1
        
        # بناء رسالة الصدارة
        start_rank = offset + 1
        leaderboard_msg = f"🏆 *المتصدرين ({start_rank}-{start_rank + len(leaderboard) - 1})* 🏆\n"
        leaderboard_msg += "━━━━━━━━━━━━━━━━━━\n"
        
        for entry in leaderboard:
            rank_display = f"{entry['rank']}."
            leaderboard_msg += f"{rank_display} @{entry['username']}\n"
            leaderboard_msg += f"   💰 {entry['total_points']:,} نقطة"
            leaderboard_msg += f" | ✅ {entry['successful']} نجاح"
            leaderboard_msg += f" | 📊 {entry['success_rate']}%\n\n"
        
        if has_more:
            leaderboard_msg += f"📄 لإظهار المزيد، ارسل `nx`"
        else:
            leaderboard_msg += f"🏁 انتهت قائمة المتصدرين"
            # تنظيف الذاكرة
            if room in USER_LISTS_CACHE and bot_username in USER_LISTS_CACHE[room]:
                del USER_LISTS_CACHE[room][bot_username]["leaderboard_page"]
        
        await send_group_msg(ws, room, leaderboard_msg)
    
    # إحصائيات اللعبة
    elif msg == "احصائيات الرشوة":
        bribe_data = load_bribe_data()
        
        total_bribes = bribe_data.get("total_bribes", 0)
        total_success = bribe_data.get("total_success", 0)
        total_failed = bribe_data.get("total_failed", 0)
        
        if total_bribes == 0:
            await send_group_msg(ws, room, "📊 لا توجد إحصائيات للعبة الرشوة بعد!")
            return
        
        success_rate = (total_success / total_bribes) * 100
        failed_rate = (total_failed / total_bribes) * 100
        
        # أفضل 3 لاعبين
        top_players, _ = get_bribe_leaderboard(limit=3, offset=0)
        
        stats_msg = "📊 *إحصائيات لعبة الرشوة* 📊\n"
        stats_msg += "━━━━━━━━━━━━━━━━━━\n"
        stats_msg += f"🎮 إجمالي المحاولات: {total_bribes:,}\n"
        stats_msg += f"✅ المحاولات الناجحة: {total_success:,} ({success_rate:.1f}%)\n"
        stats_msg += f"❌ المحاولات الفاشلة: {total_failed:,} ({failed_rate:.1f}%)\n"
        
        if top_players:
            stats_msg += "\n🏆 *أفضل اللاعبين*:\n"
            for player in top_players:
                medal = ""
                if player["rank"] == 1:
                    medal = "🥇"
                elif player["rank"] == 2:
                    medal = "🥈"
                elif player["rank"] == 3:
                    medal = "🥉"
                
                stats_msg += f"{medal} @{player['username']}: {player['total_points']:,} نقطة\n"
        
        stats_msg += "\n💡 *معلومات اللعبة*:\n"
        stats_msg += f"• ربح ناجح: +{GAME_POINTS['bribe']['win']:,} نقطة\n"
        stats_msg += f"• خسارة شرطة: {GAME_POINTS['bribe']['lose_police']:,} نقطة\n"
        stats_msg += f"• خسارة رفض: {GAME_POINTS['bribe']['lose_report']:,} نقطة\n"
        stats_msg += f"• وقت الانتظار: {GAME_POINTS['bribe']['cooldown']//60} دقيقة\n"
        
        await send_group_msg(ws, room, stats_msg)

TRAVEL_COOLDOWN = 1800  # 30 دقيقة بين كل سفر
TRAVEL_POINTS = {
    "common": {"win": 50, "lose": -10},
    "rare": {"win": 100, "lose": -20},
    "epic": {"win": 200, "lose": -30},
    "legendary": {"win": 500, "lose": -50}
}

BRIBE_DATA_FILE = "bribe_data.json"

# 3. ثم تعريف الثوابت الأخرى للعبة السفر
COUNTRIES_FILE = "countries_data.json"
TRAVEL_COOLDOWN = 1800  # 30 دقيقة بين كل سفر
TRAVEL_POINTS = {
    "common": {"win": 50, "lose": -10},
    "rare": {"win": 100, "lose": -20},
    "epic": {"win": 200, "lose": -30},
    "legendary": {"win": 500, "lose": -50}
}

COUNTRIES_FILE = "countries_data.json"


# نظام الدول
COUNTRIES_DATA = {
    # دول عربية
    "السعودية": {"type": "common", "continent": "آسيا", "capital": "الرياض", "language": "العربية", "currency": "ريال سعودي"},
    "مصر": {"type": "common", "continent": "أفريقيا", "capital": "القاهرة", "language": "العربية", "currency": "جنيه مصري"},
    "الإمارات": {"type": "rare", "continent": "آسيا", "capital": "أبو ظبي", "language": "العربية", "currency": "درهم إماراتي"},
    "الكويت": {"type": "common", "continent": "آسيا", "capital": "الكويت", "language": "العربية", "currency": "دينار كويتي"},
    "قطر": {"type": "rare", "continent": "آسيا", "capital": "الدوحة", "language": "العربية", "currency": "ريال قطري"},
    "عُمان": {"type": "common", "continent": "آسيا", "capital": "مسقط", "language": "العربية", "currency": "ريال عماني"},
    "البحرين": {"type": "common", "continent": "آسيا", "capital": "المنامة", "language": "العربية", "currency": "دينار بحريني"},
    "العراق": {"type": "common", "continent": "آسيا", "capital": "بغداد", "language": "العربية", "currency": "دينار عراقي"},
    "الأردن": {"type": "common", "continent": "آسيا", "capital": "عمان", "language": "العربية", "currency": "دينار أردني"},
    "لبنان": {"type": "common", "continent": "آسيا", "capital": "بيروت", "language": "العربية", "currency": "ليرة لبنانية"},
    "سوريا": {"type": "common", "continent": "آسيا", "capital": "دمشق", "language": "العربية", "currency": "ليرة سورية"},
    "اليمن": {"type": "common", "continent": "آسيا", "capital": "صنعاء", "language": "العربية", "currency": "ريال يمني"},
    "السودان": {"type": "common", "continent": "أفريقيا", "capital": "الخرطوم", "language": "العربية", "currency": "جنيه سوداني"},
    "ليبيا": {"type": "common", "continent": "أفريقيا", "capital": "طرابلس", "language": "العربية", "currency": "دينار ليبي"},
    "تونس": {"type": "common", "continent": "أفريقيا", "capital": "تونس", "language": "العربية", "currency": "دينار تونسي"},
    "الجزائر": {"type": "common", "continent": "أفريقيا", "capital": "الجزائر", "language": "العربية", "currency": "دينار جزائري"},
    "المغرب": {"type": "common", "continent": "أفريقيا", "capital": "الرباط", "language": "العربية", "currency": "درهم مغربي"},
    "موريتانيا": {"type": "common", "continent": "أفريقيا", "capital": "نواكشوط", "language": "العربية", "currency": "أوقية"},
    "جيبوتي": {"type": "common", "continent": "أفريقيا", "capital": "جيبوتي", "language": "العربية", "currency": "فرنك جيبوتي"},
    "الصومال": {"type": "common", "continent": "أفريقيا", "capital": "مقديشو", "language": "العربية", "currency": "شلن صومالي"},
    
    # دول آسيوية
    "اليابان": {"type": "epic", "continent": "آسيا", "capital": "طوكيو", "language": "اليابانية", "currency": "ين ياباني"},
    "الصين": {"type": "rare", "continent": "آسيا", "capital": "بكين", "language": "الصينية", "currency": "يوان"},
    "كوريا الجنوبية": {"type": "rare", "continent": "آسيا", "capital": "سيول", "language": "الكورية", "currency": "وون كوري جنوبي"},
    "الهند": {"type": "common", "continent": "آسيا", "capital": "نيودلهي", "language": "الهندية", "currency": "روبية هندية"},
    "تركيا": {"type": "rare", "continent": "آسيا", "capital": "أنقرة", "language": "التركية", "currency": "ليرة تركية"},
    "إيران": {"type": "common", "continent": "آسيا", "capital": "طهران", "language": "الفارسية", "currency": "ريال إيراني"},
    "أندونيسيا": {"type": "common", "continent": "آسيا", "capital": "جاكرتا", "language": "الإندونيسية", "currency": "روبية إندونيسية"},
    "ماليزيا": {"type": "rare", "continent": "آسيا", "capital": "كوالالمبور", "language": "الماليزية", "currency": "رينغيت ماليزي"},
    "تايلاند": {"type": "common", "continent": "آسيا", "capital": "بانكوك", "language": "التايلاندية", "currency": "بات تايلاندي"},
    "سنغافورة": {"type": "epic", "continent": "آسيا", "capital": "سنغافورة", "language": "الإنجليزية", "currency": "دولار سنغافوري"},
    "فيتنام": {"type": "common", "continent": "آسيا", "capital": "هانوي", "language": "الفيتنامية", "currency": "دونغ فيتنامي"},
    "الفلبين": {"type": "common", "continent": "آسيا", "capital": "مانيلا", "language": "الفلبينية", "currency": "بيزو فلبيني"},
    "باكستان": {"type": "common", "continent": "آسيا", "capital": "إسلام آباد", "language": "الأردية", "currency": "روبية باكستانية"},
    "بنجلاديش": {"type": "common", "continent": "آسيا", "capital": "دكا", "language": "البنغالية", "currency": "تاكا بنغلاديشي"},
    "سريلانكا": {"type": "common", "continent": "آسيا", "capital": "كولومبو", "language": "السنهالية", "currency": "روبية سريلانكية"},
    "نيبال": {"type": "common", "continent": "آسيا", "capital": "كاتماندو", "language": "النيبالية", "currency": "روبية نيبالية"},
    "بوتان": {"type": "rare", "continent": "آسيا", "capital": "تيمفو", "language": "الزونخا", "currency": "نغولترم بوتاني"},
    "منغوليا": {"type": "rare", "continent": "آسيا", "capital": "أولان باتور", "language": "المنغولية", "currency": "توغروغ منغولي"},
    "كازاخستان": {"type": "common", "continent": "آسيا", "capital": "أستانا", "language": "الكازاخية", "currency": "تينغ كازاخستاني"},
    "أوزبكستان": {"type": "common", "continent": "آسيا", "capital": "طشقند", "language": "الأوزبكية", "currency": "سوم أوزبكستاني"},
    
    # دول أوروبية
    "فرنسا": {"type": "epic", "continent": "أوروبا", "capital": "باريس", "language": "الفرنسية", "currency": "يورو"},
    "ألمانيا": {"type": "epic", "continent": "أوروبا", "capital": "برلين", "language": "الألمانية", "currency": "يورو"},
    "إيطاليا": {"type": "epic", "continent": "أوروبا", "capital": "روما", "language": "الإيطالية", "currency": "يورو"},
    "إسبانيا": {"type": "rare", "continent": "أوروبا", "capital": "مدريد", "language": "الإسبانية", "currency": "يورو"},
    "بريطانيا": {"type": "legendary", "continent": "أوروبا", "capital": "لندن", "language": "الإنجليزية", "currency": "جنيه إسترليني"},
    "روسيا": {"type": "rare", "continent": "أوروبا", "capital": "موسكو", "language": "الروسية", "currency": "روبل روسي"},
    "هولندا": {"type": "rare", "continent": "أوروبا", "capital": "أمستردام", "language": "الهولندية", "currency": "يورو"},
    "بلجيكا": {"type": "rare", "continent": "أوروبا", "capital": "بروكسل", "language": "الهولندية", "currency": "يورو"},
    "سويسرا": {"type": "epic", "continent": "أوروبا", "capital": "برن", "language": "الألمانية", "currency": "فرنك سويسري"},
    "السويد": {"type": "rare", "continent": "أوروبا", "capital": "ستوكهولم", "language": "السويدية", "currency": "كرونة سويدية"},
    "النرويج": {"type": "rare", "continent": "أوروبا", "capital": "أوسلو", "language": "النرويجية", "currency": "كرونة نرويجية"},
    "الدنمارك": {"type": "rare", "continent": "أوروبا", "capital": "كوبنهاغن", "language": "الدنماركية", "currency": "كرونة دانمركية"},
    "فنلندا": {"type": "rare", "continent": "أوروبا", "capital": "هلسنكي", "language": "الفنلندية", "currency": "يورو"},
    "بولندا": {"type": "common", "continent": "أوروبا", "capital": "وارسو", "language": "البولندية", "currency": "زلوتي بولندي"},
    "النمسا": {"type": "rare", "continent": "أوروبا", "capital": "فيينا", "language": "الألمانية", "currency": "يورو"},
    "اليونان": {"type": "common", "continent": "أوروبا", "capital": "أثينا", "language": "اليونانية", "currency": "يورو"},
    "البرتغال": {"type": "common", "continent": "أوروبا", "capital": "لشبونة", "language": "البرتغالية", "currency": "يورو"},
    "أيرلندا": {"type": "rare", "continent": "أوروبا", "capital": "دبلن", "language": "الإنجليزية", "currency": "يورو"},
    "التشيك": {"type": "common", "continent": "أوروبا", "capital": "براغ", "language": "التشيكية", "currency": "كرونة تشيكية"},
    "المجر": {"type": "common", "continent": "أوروبا", "capital": "بودابست", "language": "المجرية", "currency": "فورنت مجري"},
    
    # دول أمريكا الشمالية
    "الولايات المتحدة": {"type": "legendary", "continent": "أمريكا الشمالية", "capital": "واشنطن", "language": "الإنجليزية", "currency": "دولار أمريكي"},
    "كندا": {"type": "epic", "continent": "أمريكا الشمالية", "capital": "أوتاوا", "language": "الإنجليزية", "currency": "دولار كندي"},
    "المكسيك": {"type": "common", "continent": "أمريكا الشمالية", "capital": "مكسيكو سيتي", "language": "الإسبانية", "currency": "بيزو مكسيكي"},
    "كوبا": {"type": "rare", "continent": "أمريكا الشمالية", "capital": "هافانا", "language": "الإسبانية", "currency": "بيزو كوبي"},
    "بنما": {"type": "common", "continent": "أمريكا الشمالية", "capital": "بنما", "language": "الإسبانية", "currency": "دولار أمريكي"},
    "كوستاريكا": {"type": "common", "continent": "أمريكا الشمالية", "capital": "سان خوسيه", "language": "الإسبانية", "currency": "كولون كوستاريكي"},
    "جمهورية الدومينيكان": {"type": "common", "continent": "أمريكا الشمالية", "capital": "سانتو دومينغو", "language": "الإسبانية", "currency": "بيزو دومنيكاني"},
    "جامايكا": {"type": "common", "continent": "أمريكا الشمالية", "capital": "كينغستون", "language": "الإنجليزية", "currency": "دولار جامايكي"},
    "باهاماس": {"type": "rare", "continent": "أمريكا الشمالية", "capital": "ناساو", "language": "الإنجليزية", "currency": "دولار باهامي"},
    "هايتي": {"type": "common", "continent": "أمريكا الشمالية", "capital": "بورت أو برانس", "language": "الفرنسية", "currency": "غورد هايتي"},
    
    # دول أمريكا الجنوبية
    "البرازيل": {"type": "rare", "continent": "أمريكا الجنوبية", "capital": "برازيليا", "language": "البرتغالية", "currency": "ريال برازيلي"},
    "الأرجنتين": {"type": "rare", "continent": "أمريكا الجنوبية", "capital": "بوينس آيرس", "language": "الإسبانية", "currency": "بيزو أرجنتيني"},
    "تشيلي": {"type": "rare", "continent": "أمريكا الجنوبية", "capital": "سانتياغو", "language": "الإسبانية", "currency": "بيزو تشيلي"},
    "كولومبيا": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "بوغوتا", "language": "الإسبانية", "currency": "بيزو كولومبي"},
    "بيرو": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "ليما", "language": "الإسبانية", "currency": "سول بيروفي"},
    "فنزويلا": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "كاراكاس", "language": "الإسبانية", "currency": "بوليفار فنزويلي"},
    "الإكوادور": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "كيتو", "language": "الإسبانية", "currency": "دولار أمريكي"},
    "الأوروغواي": {"type": "rare", "continent": "أمريكا الجنوبية", "capital": "مونتفيديو", "language": "الإسبانية", "currency": "بيزو أوروغواياني"},
    "باراغواي": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "أسونسيون", "language": "الإسبانية", "currency": "غواراني باراغواياني"},
    "بوليفيا": {"type": "common", "continent": "أمريكا الجنوبية", "capital": "لاباز", "language": "الإسبانية", "currency": "بوليفيانو بوليفي"},
    
    # دول أفريقية
    "جنوب أفريقيا": {"type": "rare", "continent": "أفريقيا", "capital": "بريتوريا", "language": "الإنجليزية", "currency": "راند جنوب أفريقي"},
    "كينيا": {"type": "common", "continent": "أفريقيا", "capital": "نيروبي", "language": "السواحلية", "currency": "شلن كيني"},
    "نيجيريا": {"type": "common", "continent": "أفريقيا", "capital": "أبوجا", "language": "الإنجليزية", "currency": "نيرا نيجيري"},
    "غانا": {"type": "common", "continent": "أفريقيا", "capital": "أكرا", "language": "الإنجليزية", "currency": "سيدي غاني"},
    "إثيوبيا": {"type": "common", "continent": "أفريقيا", "capital": "أديس أبابا", "language": "الأمهرية", "currency": "بير إثيوبي"},
    "تنزانيا": {"type": "common", "continent": "أفريقيا", "capital": "دودوما", "language": "السواحلية", "currency": "شلن تنزاني"},
    "أوغندا": {"type": "common", "continent": "أفريقيا", "capital": "كامبالا", "language": "الإنجليزية", "currency": "شلن أوغندي"},
    "رواندا": {"type": "common", "continent": "أفريقيا", "capital": "كيغالي", "language": "الكينيارواندا", "currency": "فرنك رواندي"},
    "أنغولا": {"type": "common", "continent": "أفريقيا", "capital": "لواندا", "language": "البرتغالية", "currency": "كوانزا أنغولي"},
    "موزمبيق": {"type": "common", "continent": "أفريقيا", "capital": "مابوتو", "language": "البرتغالية", "currency": "متكال موزمبيقي"},
    
    # دول أوقيانوسيا
    "أستراليا": {"type": "epic", "continent": "أوقيانوسيا", "capital": "كانبرا", "language": "الإنجليزية", "currency": "دولار أسترالي"},
    "نيوزيلندا": {"type": "rare", "continent": "أوقيانوسيا", "capital": "ويلينغتون", "language": "الإنجليزية", "currency": "دولار نيوزيلندي"},
    "فيجي": {"type": "common", "continent": "أوقيانوسيا", "capital": "سوفا", "language": "الإنجليزية", "currency": "دولار فيجي"},
    "بابوا غينيا الجديدة": {"type": "common", "continent": "أوقيانوسيا", "capital": "بورت مورسبي", "language": "الإنجليزية", "currency": "كينا بابوا غينيا الجديدة"},
    "ساموا": {"type": "common", "continent": "أوقيانوسيا", "capital": "أبيا", "language": "الساموية", "currency": "تالا ساموي"},
    "تونغا": {"type": "common", "continent": "أوقيانوسيا", "capital": "نوكو ألوفا", "language": "التونغية", "currency": "بانغا تونغي"}
}

# تخزين رحلات المستخدمين
USER_TRAVELS = {}  # {username: {"current_country": "", "visited": [], "last_travel": 0}}

def load_travel_data():
    """تحميل بيانات سفر المستخدمين"""
    global USER_TRAVELS
    try:
        if os.path.exists(COUNTRIES_FILE):
            with open(COUNTRIES_FILE, 'r', encoding='utf-8') as f:
                USER_TRAVELS = json.load(f)
            print(f"✅ تم تحميل بيانات سفر {len(USER_TRAVELS)} مستخدم")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات السفر: {e}")
        USER_TRAVELS = {}

def save_travel_data():
    """حفظ بيانات سفر المستخدمين"""
    try:
        with open(COUNTRIES_FILE, 'w', encoding='utf-8') as f:
            json.dump(USER_TRAVELS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات السفر")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات السفر: {e}")

def get_country_emoji(country_name):
    """الحصول على إيموجي العلم للدولة"""
    country_emojis = {
        "السعودية": "🇸🇦", "مصر": "🇪🇬", "الإمارات": "🇦🇪", "الكويت": "🇰🇼",
        "قطر": "🇶🇦", "عُمان": "🇴🇲", "البحرين": "🇧🇭", "العراق": "🇮🇶",
        "الأردن": "🇯🇴", "لبنان": "🇱🇧", "سوريا": "🇸🇾", "اليمن": "🇾🇪",
        "السودان": "🇸🇩", "ليبيا": "🇱🇾", "تونس": "🇹🇳", "الجزائر": "🇩🇿",
        "المغرب": "🇲🇦", "موريتانيا": "🇲🇷", "جيبوتي": "🇩🇯", "الصومال": "🇸🇴",
        "اليابان": "🇯🇵", "الصين": "🇨🇳", "كوريا الجنوبية": "🇰🇷", "الهند": "🇮🇳",
        "تركيا": "🇹🇷", "إيران": "🇮🇷", "أندونيسيا": "🇮🇩", "ماليزيا": "🇲🇾",
        "تايلاند": "🇹🇭", "سنغافورة": "🇸🇬", "فيتنام": "🇻🇳", "الفلبين": "🇵🇭",
        "باكستان": "🇵🇰", "بنجلاديش": "🇧🇩", "سريلانكا": "🇱🇰", "نيبال": "🇳🇵",
        "بوتان": "🇧🇹", "منغوليا": "🇲🇳", "كازاخستان": "🇰🇿", "أوزبكستان": "🇺🇿",
        "فرنسا": "🇫🇷", "ألمانيا": "🇩🇪", "إيطاليا": "🇮🇹", "إسبانيا": "🇪🇸",
        "بريطانيا": "🇬🇧", "روسيا": "🇷🇺", "هولندا": "🇳🇱", "بلجيكا": "🇧🇪",
        "سويسرا": "🇨🇭", "السويد": "🇸🇪", "النرويج": "🇳🇴", "الدنمارك": "🇩🇰",
        "فنلندا": "🇫🇮", "بولندا": "🇵🇱", "النمسا": "🇦🇹", "اليونان": "🇬🇷",
        "البرتغال": "🇵🇹", "أيرلندا": "🇮🇪", "التشيك": "🇨🇿", "المجر": "🇭🇺",
        "الولايات المتحدة": "🇺🇸", "كندا": "🇨🇦", "المكسيك": "🇲🇽", "كوبا": "🇨🇺",
        "بنما": "🇵🇦", "كوستاريكا": "🇨🇷", "جمهورية الدومينيكان": "🇩🇴", "جامايكا": "🇯🇲",
        "باهاماس": "🇧🇸", "هايتي": "🇭🇹", "البرازيل": "🇧🇷", "الأرجنتين": "🇦🇷",
        "تشيلي": "🇨🇱", "كولومبيا": "🇨🇴", "بيرو": "🇵🇪", "فنزويلا": "🇻🇪",
        "الإكوادور": "🇪🇨", "الأوروغواي": "🇺🇾", "باراغواي": "🇵🇾", "بوليفيا": "🇧🇴",
        "جنوب أفريقيا": "🇿🇦", "كينيا": "🇰🇪", "نيجيريا": "🇳🇬", "غانا": "🇬🇭",
        "إثيوبيا": "🇪🇹", "تنزانيا": "🇹🇿", "أوغندا": "🇺🇬", "رواندا": "🇷🇼",
        "أنغولا": "🇦🇴", "موزمبيق": "🇲🇿", "أستراليا": "🇦🇺", "نيوزيلندا": "🇳🇿",
        "فيجي": "🇫🇯", "بابوا غينيا الجديدة": "🇵🇬", "ساموا": "🇼🇸", "تونغا": "🇹🇴"
    }
    return country_emojis.get(country_name, "🏳️")

def get_country_type_emoji(country_type):
    """الحصول على إيموجي نوع الدولة"""
    type_emojis = {
        "common": "🟢",    # عادي
        "rare": "🔵",      # نادر
        "epic": "🟣",      # ملحمي
        "legendary": "🟡"  # أسطوري
    }
    return type_emojis.get(country_type, "⚪")

async def handle_travel_game(ws, data, bot_username, is_silent):
    """لعبة السفر إلى دول"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # تحميل بيانات السفر
    load_travel_data()
    
    # أمر السفر
    if msg == "سفرني":
        current_time = time.time()
        
        # التحقق من التبريد
        if frm in USER_TRAVELS:
            last_travel = USER_TRAVELS[frm].get("last_travel", 0)
            if current_time - last_travel < TRAVEL_COOLDOWN:
                remaining = int(TRAVEL_COOLDOWN - (current_time - last_travel))
                minutes = remaining // 60
                seconds = remaining % 60
                
                await send_group_msg(ws, room,
                    f"⏳ @{frm} يجب الانتظار قبل السفر مرة أخرى!\n"
                    f"✈️ الوقت المتبقي: {minutes} دقيقة و {seconds} ثانية"
                )
                return
        
        # اختيار دولة عشوائية
        countries_list = list(COUNTRIES_DATA.keys())
        target_country = random.choice(countries_list)
        country_data = COUNTRIES_DATA[target_country]
        
        # تحديث بيانات المستخدم
        if frm not in USER_TRAVELS:
            USER_TRAVELS[frm] = {
                "current_country": target_country,
                "visited": [target_country],
                "last_travel": current_time,
                "total_travels": 1,
                "points": 0
            }
        else:
            USER_TRAVELS[frm]["current_country"] = target_country
            USER_TRAVELS[frm]["last_travel"] = current_time
            USER_TRAVELS[frm]["total_travels"] = USER_TRAVELS[frm].get("total_travels", 0) + 1
            
            # إضافة الدولة إلى القائمة إذا لم تكن موجودة
            if target_country not in USER_TRAVELS[frm]["visited"]:
                USER_TRAVELS[frm]["visited"].append(target_country)
        
        # حساب النقاط
        points_won = TRAVEL_POINTS[country_data["type"]]["win"]
        USER_TRAVELS[frm]["points"] = USER_TRAVELS[frm].get("points", 0) + points_won
        
        # حفظ البيانات
        save_travel_data()
        
        # بناء رسالة السفر
        travel_msg = f"""
✈️━━━━━━━━━━━━━━━━━━✈️
🎫 *تذكرة سفر جديدة* 🎫
👤 المسافر: @{frm}
🏁 الوجهة: {target_country} {get_country_emoji(target_country)}
━━━━━━━━━━━━━━━━━━
📊 *معلومات الوجهة*:
├─ {get_country_type_emoji(country_data["type"])} النوع: {country_data["type"]}
├─ 🌍 القارة: {country_data["continent"]}
├─ 🏛️ العاصمة: {country_data["capital"]}
├─ 💬 اللغة: {country_data["language"]}
└─ 💰 العملة: {country_data["currency"]}
━━━━━━━━━━━━━━━━━━
🏆 *الجائزة*:
└─ +{points_won} نقطة سفر 🎯
━━━━━━━━━━━━━━━━━━
📈 *إحصائياتك*:
├─ الدول التي زرتها: {len(USER_TRAVELS[frm]["visited"])}
├─ إجمالي الرحلات: {USER_TRAVELS[frm]["total_travels"]}
└─ النقاط الإجمالية: {USER_TRAVELS[frm]["points"]}
✈️━━━━━━━━━━━━━━━━━━✈️
        """
        
        await send_group_msg(ws, room, travel_msg)
        
        # تحديث نقاط اللعبة الرئيسية
        update_user_points(frm, points_won, "travel")
    
    # أمر موقعي (لعرض الدولة الحالية)
    elif msg == "موقعي":
        if frm not in USER_TRAVELS or not USER_TRAVELS[frm].get("current_country"):
            await send_group_msg(ws, room,
                f"❌ @{frm} لم تسافر بعد!\n"
                f"✈️ اكتب `سفرني` لتبدأ رحلتك الأولى"
            )
            return
        
        current_country = USER_TRAVELS[frm]["current_country"]
        country_data = COUNTRIES_DATA[current_country]
        
        location_msg = f"""
📍━━━━━━━━━━━━━━━━━━📍
🗺️ *موقعك الحالي* 🗺️
👤 المسافر: @{frm}
🏁 الدولة: {current_country} {get_country_emoji(current_country)}
━━━━━━━━━━━━━━━━━━
📊 *معلومات الموقع*:
├─ {get_country_type_emoji(country_data["type"])} النوع: {country_data["type"]}
├─ 🌍 القارة: {country_data["continent"]}
├─ 🏛️ العاصمة: {country_data["capital"]}
├─ 💬 اللغة: {country_data["language"]}
└─ 💰 العملة: {country_data["currency"]}
━━━━━━━━━━━━━━━━━━
📅 *آخر سفر*:
└─ {time.ctime(USER_TRAVELS[frm].get("last_travel", 0))}
📍━━━━━━━━━━━━━━━━━━📍
        """
        
        await send_group_msg(ws, room, location_msg)
    
    # أمر سجل رحلاتي
    elif msg == "رحلاتي":
        if frm not in USER_TRAVELS or not USER_TRAVELS[frm].get("visited"):
            await send_group_msg(ws, room,
                f"❌ @{frm} ليس لديك رحلات مسجلة!\n"
                f"✈️ اكتب `سفرني` لتبدأ رحلتك الأولى"
            )
            return
        
        visited_countries = USER_TRAVELS[frm]["visited"]
        total_travels = USER_TRAVELS[frm].get("total_travels", 0)
        total_points = USER_TRAVELS[frm].get("points", 0)
        
        # تقسيم الدول إلى مجموعات من 10
        chunks = [visited_countries[i:i+10] for i in range(0, len(visited_countries), 10)]
        
        travel_history = f"""
📖━━━━━━━━━━━━━━━━━━📖
🗺️ *سجل رحلات @{frm}* 🗺️
━━━━━━━━━━━━━━━━━━
📊 *الإحصائيات*:
├─ الدول التي زرتها: {len(visited_countries)} من {len(COUNTRIES_DATA)}
├─ إجمالي الرحلات: {total_travels}
└─ النقاط الإجمالية: {total_points}
━━━━━━━━━━━━━━━━━━
        """
        
        # عرض المجموعة الأولى
        if chunks:
            first_chunk = chunks[0]
            countries_list = "\n".join([f"• {country} {get_country_emoji(country)}" for country in first_chunk])
            travel_history += f"📋 *الدول التي زرتها (1/{len(chunks)})*:\n{countries_list}"
        
        await send_group_msg(ws, room, travel_history)
        
        # إذا كان هناك أكثر من مجموعة، حفظ للإشارة للمجموعات التالية
        if len(chunks) > 1:
            if room not in USER_LISTS_CACHE:
                USER_LISTS_CACHE[room] = {}
            
            USER_LISTS_CACHE[room][f"travels_{frm}"] = {
                "chunks": chunks,
                "index": 0,
                "user": frm,
                "time": time.time()
            }
            
            await send_group_msg(ws, room,
                f"📄 للمزيد من الدول، اكتب `رحلاتي+`"
            )
    
    # أمر لعرض المزيد من الدول
    elif msg == "رحلاتي+":
        cache_key = f"travels_{frm}"
        
        if (room in USER_LISTS_CACHE and 
            cache_key in USER_LISTS_CACHE[room]):
            
            cache_data = USER_LISTS_CACHE[room][cache_key]
            chunks = cache_data["chunks"]
            current_index = cache_data["index"] + 1
            
            if current_index >= len(chunks):
                await send_group_msg(ws, room, "🏁 انتهت قائمة الدول التي زرتها!")
                del USER_LISTS_CACHE[room][cache_key]
                return
            
            # عرض المجموعة التالية
            current_chunk = chunks[current_index]
            countries_list = "\n".join([f"• {country} {get_country_emoji(country)}" for country in current_chunk])
            
            next_msg = f"📋 *الدول التي زرتها ({current_index + 1}/{len(chunks)})*:\n{countries_list}"
            
            # تحديث الفهرس
            USER_LISTS_CACHE[room][cache_key]["index"] = current_index
            
            # إذا كانت آخر مجموعة
            if current_index == len(chunks) - 1:
                next_msg += "\n\n🏁 انتهت قائمة الدول التي زرتها!"
                del USER_LISTS_CACHE[room][cache_key]
            else:
                next_msg += f"\n\n📄 للمزيد، اكتب `رحلاتي+`"
            
            await send_group_msg(ws, room, next_msg)
        else:
            await send_group_msg(ws, room, "⚠️ استخدم `رحلاتي` أولاً")
    
    # أمر القارات
    elif msg == "القارات":
        continents_data = {}
        for country, data in COUNTRIES_DATA.items():
            continent = data["continent"]
            if continent not in continents_data:
                continents_data[continent] = {"countries": 0, "types": {"common": 0, "rare": 0, "epic": 0, "legendary": 0}}
            continents_data[continent]["countries"] += 1
            continents_data[continent]["types"][data["type"]] += 1
        
        continents_msg = f"""
🌍━━━━━━━━━━━━━━━━━━🌍
*قارات العالم في اللعبة* 🌏
━━━━━━━━━━━━━━━━━━
"""
        for continent, data in continents_data.items():
            continents_msg += f"\n📍 **{continent}**:\n"
            continents_msg += f"├─ 🏳️ الدول: {data['countries']} دولة\n"
            continents_msg += f"├─ 🟢 عادي: {data['types']['common']}\n"
            continents_msg += f"├─ 🔵 نادر: {data['types']['rare']}\n"
            continents_msg += f"├─ 🟣 ملحمي: {data['types']['epic']}\n"
            continents_msg += f"└─ 🟡 أسطوري: {data['types']['legendary']}\n"
        
        continents_msg += f"""
━━━━━━━━━━━━━━━━━━
📊 *الإجمالي*:
├─ 🏳️ عدد الدول: {len(COUNTRIES_DATA)}
├─ 🟢 عادي: {sum(1 for d in COUNTRIES_DATA.values() if d['type'] == 'common')}
├─ 🔵 نادر: {sum(1 for d in COUNTRIES_DATA.values() if d['type'] == 'rare')}
├─ 🟣 ملحمي: {sum(1 for d in COUNTRIES_DATA.values() if d['type'] == 'epic')}
└─ 🟡 أسطوري: {sum(1 for d in COUNTRIES_DATA.values() if d['type'] == 'legendary')}
🌍━━━━━━━━━━━━━━━━━━🌍
        """
        
        await send_group_msg(ws, room, continents_msg)
    
    # أمر البحث عن دولة
    elif msg.startswith("دولة "):
        try:
            country_name = msg[5:].strip()
            found_country = None
            
            # البحث عن الدولة
            for country in COUNTRIES_DATA.keys():
                if country_name in country or country.startswith(country_name):
                    found_country = country
                    break
            
            if not found_country:
                await send_group_msg(ws, room,
                    f"❌ الدولة '{country_name}' غير موجودة في قاعدة البيانات!\n"
                    f"🔍 جرب اسم آخر أو استخدم `سفرني` لزيارة دولة جديدة"
                )
                return
            
            country_data = COUNTRIES_DATA[found_country]
            
            # التحقق إذا كان المستخدم زار هذه الدولة
            has_visited = False
            if frm in USER_TRAVELS and found_country in USER_TRAVELS[frm].get("visited", []):
                has_visited = True
            
            search_msg = f"""
🔍━━━━━━━━━━━━━━━━━━🔍
*معلومات عن {found_country}* {get_country_emoji(found_country)}
━━━━━━━━━━━━━━━━━━
📊 *البيانات الأساسية*:
├─ {get_country_type_emoji(country_data["type"])} النوع: {country_data["type"]}
├─ 🌍 القارة: {country_data["continent"]}
├─ 🏛️ العاصمة: {country_data["capital"]}
├─ 💬 اللغة: {country_data["language"]}
└─ 💰 العملة: {country_data["currency"]}
━━━━━━━━━━━━━━━━━━
🎯 *الجائزة المحتملة*:
└─ {TRAVEL_POINTS[country_data["type"]]["win"]} نقطة سفر
━━━━━━━━━━━━━━━━━━
"""
            if has_visited:
                search_msg += "✅ **لقد زرتَ هذه الدولة من قبل!**"
            else:
                search_msg += "❌ **لم تزر هذه الدولة بعد**"
            
            search_msg += "\n🔍━━━━━━━━━━━━━━━━━━🔍"
            
            await send_group_msg(ws, room, search_msg)
            
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في البحث: {str(e)}")
    
    # أمر إحصائيات السفر
    elif msg == "احصائيات السفر":
        total_users = len(USER_TRAVELS)
        if total_users == 0:
            await send_group_msg(ws, room, "📊 لا توجد إحصائيات سفر بعد!")
            return
        
        # حساب أفضل المسافرين
        top_travelers = sorted(
            USER_TRAVELS.items(),
            key=lambda x: x[1].get("points", 0),
            reverse=True
        )[:5]
        
        stats_msg = f"""
📊━━━━━━━━━━━━━━━━━━📊
*إحصائيات لعبة السفر* ✈️
━━━━━━━━━━━━━━━━━━
📈 *الأرقام العامة*:
├─ 👥 إجمالي المسافرين: {total_users}
├─ 🏳️ الدول المتاحة: {len(COUNTRIES_DATA)}
├─ 🌍 القارات: 6 قارات
└─ ⭐ أنواع الدول: 4 أنواع
━━━━━━━━━━━━━━━━━━
🏆 *أفضل 5 مسافرين*:
"""
        for idx, (username, data) in enumerate(top_travelers, 1):
            medal = ""
            if idx == 1:
                medal = "🥇"
            elif idx == 2:
                medal = "🥈"
            elif idx == 3:
                medal = "🥉"
            else:
                medal = f"{idx}."
            
            stats_msg += f"{medal} @{username}: {data.get('points', 0)} نقطة | {len(data.get('visited', []))} دولة\n"
        
        # إحصائيات المستخدم الحالي
        if frm in USER_TRAVELS:
            user_data = USER_TRAVELS[frm]
            stats_msg += f"""
━━━━━━━━━━━━━━━━━━
👤 *إحصائياتك الشخصية*:
├─ 🎯 نقاطك: {user_data.get('points', 0)}
├─ 🏳️ دول زرتُها: {len(user_data.get('visited', []))}
├─ ✈️ رحلاتك: {user_data.get('total_travels', 0)}
└─ 🏆 ترتيبك: {get_user_travel_rank(frm)} من {total_users}
        """
        
        stats_msg += "\n📊━━━━━━━━━━━━━━━━━━📊"
        
        await send_group_msg(ws, room, stats_msg)
    
    # أمر مساعدة السفر
    elif msg == "مساعدة السفر":
        help_msg = f"""
✈️━━━━━━━━━━━━━━━━━━✈️
*لعبة السفر إلى دول العالم* 🌍
━━━━━━━━━━━━━━━━━━
🎮 *الأوامر الرئيسية*:
├─ `سفرني` - السفر لدولة عشوائية ✈️
├─ `موقعي` - عرض موقعك الحالي 📍
├─ `رحلاتي` - سجل رحلاتك 📖
├─ `رحلاتي+` - عرض المزيد من الرحلات 📄
├─ `القارات` - عرض قارات العالم 🌍
├─ `دولة [اسم]` - البحث عن دولة 🔍
└─ `احصائيات السفر` - إحصائيات اللعبة 📊
━━━━━━━━━━━━━━━━━━
🎯 *أنواع الدول وجوائزها*:
├─ 🟢 **عادي**: +{TRAVEL_POINTS['common']['win']} نقطة
├─ 🔵 **نادر**: +{TRAVEL_POINTS['rare']['win']} نقطة
├─ 🟣 **ملحمي**: +{TRAVEL_POINTS['epic']['win']} نقطة
└─ 🟡 **أسطوري**: +{TRAVEL_POINTS['legendary']['win']} نقطة
━━━━━━━━━━━━━━━━━━
⏰ *وقت الانتظار بين الرحلات*:
└─ {TRAVEL_COOLDOWN // 60} دقيقة
━━━━━━━━━━━━━━━━━━
🏆 *الهدف*:
زيارة جميع الدول ({len(COUNTRIES_DATA)} دولة)
وتجميع أكبر عدد من النقاط!
✈️━━━━━━━━━━━━━━━━━━✈️
        """
        
        await send_group_msg(ws, room, help_msg)

def get_user_travel_rank(username):
    """الحصول على ترتيب المستخدم في لعبة السفر"""
    if username not in USER_TRAVELS:
        return "غير مصنف"
    
    sorted_users = sorted(
        USER_TRAVELS.items(),
        key=lambda x: x[1].get("points", 0),
        reverse=True
    )
    
    for idx, (uname, _) in enumerate(sorted_users, 1):
        if uname == username:
            return idx
    
    return "غير مصنف"



def is_master_or_assistant(username):
    """التحقق إذا كان المستخدم ماستر أو مساعد"""
    return username == MASTER_ACCOUNT or username in MASTER_ASSISTANTS

# تحديث دالة load_points_data لتحميل بيانات السفر
def load_points_data():
    """تحميل بيانات النقاط من الملف"""
    try:
        if os.path.exists(POINTS_FILE):
            with open(POINTS_FILE, 'r', encoding='utf-8') as f:
                data = json.load(f)
                
                # دمج بيانات السفر مع النقاط
                load_travel_data()
                for username, travel_data in USER_TRAVELS.items():
                    if username not in data:
                        data[username] = {"points": 0, "games": {}}
                    # إضافة نقاط السفر
                    if "travel" not in data[username]["games"]:
                        data[username]["games"]["travel"] = {
                            "wins": len(travel_data.get("visited", [])),
                            "losses": 0,
                            "total_points": travel_data.get("points", 0)
                        }
                
                return data
    except Exception as e:
        print(f"خطأ في تحميل النقاط: {e}")
    return {}


# أضف في الثوابت
STAR_SYSTEM = {
    "stars": ["⭐", "🌟", "✨", "💫", "🎖️", "🏆", "🎗️", "🏅", "🥇", "👑"],
    "star_colors": {
        "bronze": "🟤",
        "silver": "⚪", 
        "gold": "🟡",
        "platinum": "🔵",
        "diamond": "💎"
    },
    "achievements": {
        "welcome": {"name": "المترحب", "stars": 1, "color": "bronze"},
        "helper": {"name": "المساعد", "stars": 2, "color": "silver"},
        "friend": {"name": "الصديق", "stars": 3, "color": "gold"},
        "leader": {"name": "القائد", "stars": 4, "color": "platinum"},
        "legend": {"name": "الأسطورة", "stars": 5, "color": "diamond"}
    }
}

USER_STARS = {}  # {username: {"stars": 5, "color": "gold", "achievements": []}}

async def handle_star_system(ws, data, bot_username, is_silent):
    """نظام النجوم والتقدير"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # إعطاء نجمة
    if msg.startswith("نجمة @"):
        try:
            target = msg.split("@")[1].strip()
            
            if target == frm:
                await send_group_msg(ws, room, "⚠️ لا يمكنك إعطاء نفسك نجمة!")
                return
            
            # تحديث نجمة المستهدف
            if target not in USER_STARS:
                USER_STARS[target] = {"stars": 0, "color": "bronze", "achievements": []}
            
            USER_STARS[target]["stars"] += 1
            
            # ترقية اللون حسب عدد النجوم
            if USER_STARS[target]["stars"] >= 20:
                USER_STARS[target]["color"] = "diamond"
            elif USER_STARS[target]["stars"] >= 15:
                USER_STARS[target]["color"] = "platinum"
            elif USER_STARS[target]["stars"] >= 10:
                USER_STARS[target]["color"] = "gold"
            elif USER_STARS[target]["stars"] >= 5:
                USER_STARS[target]["color"] = "silver"
            
            star_display = STAR_SYSTEM["star_colors"][USER_STARS[target]["color"]]
            
            await send_group_msg(ws, room,
                f"""
⭐━━━━━━━━━━━━━━━━━━⭐
   ✨ **نجمة جديدة** ✨
   
   👤 @{target}
   ⭐ {star_display} × {USER_STARS[target]['stars']}
   
   🎁 من @{frm}
   💖 شكراً على الإيجابية!
⭐━━━━━━━━━━━━━━━━━━⭐
                """
            )
            
            # التحقق من الإنجازات
            await check_achievements(ws, room, target)
            
        except:
            pass
    
    # عرض نجومي
    elif msg == "نجومي":
        if frm not in USER_STARS:
            USER_STARS[frm] = {"stars": 0, "color": "bronze", "achievements": []}
        
        star_display = STAR_SYSTEM["star_colors"][USER_STARS[frm]["color"]]
        achievements = "\n".join(USER_STARS[frm]["achievements"])
        
        await send_group_msg(ws, room,
            f"""
🌟━━━━━━━━━━━━━━━━━━🌟
   📊 **نجوم @{frm}**
   
   ⭐ {star_display} × {USER_STARS[frm]['stars']}
   🎨 اللون: {USER_STARS[frm]['color']}
   
   🏆 **الإنجازات:**
   {achievements if achievements else 'لا توجد إنجازات بعد'}
🌟━━━━━━━━━━━━━━━━━━🌟
            """
        )
    
    # لوحة النجوم
    elif msg == "توب النجوم":
        if not USER_STARS:
            await send_group_msg(ws, room, "⭐ لا توجد نجوم مسجلة بعد!")
            return
        
        top_users = sorted(
            USER_STARS.items(),
            key=lambda x: x[1]["stars"],
            reverse=True
        )[:10]
        
        leaderboard = "🏆 **أفضل 10 في النجوم** 🏆\n━━━━━━━━━━━━━━━━━━\n"
        
        for idx, (username, data) in enumerate(top_users, 1):
            medal = ""
            if idx == 1:
                medal = "🥇"
            elif idx == 2:
                medal = "🥈"
            elif idx == 3:
                medal = "🥉"
            else:
                medal = f"{idx}."
            
            star_display = STAR_SYSTEM["star_colors"][data["color"]]
            leaderboard += f"{medal} @{username}: {star_display} × {data['stars']}\n"
        
        await send_group_msg(ws, room, leaderboard)

async def check_achievements(ws, room, username):
    """التحقق من الإنجازات"""
    if username not in USER_STARS:
        return
    
    stars_count = USER_STARS[username]["stars"]
    achievements = USER_STARS[username]["achievements"]
    
    # إنجازات بناءً على عدد النجوم
    if stars_count >= 1 and "welcome" not in achievements:
        achievements.append("🎉 المترحب (نجمة أولى)")
        await send_group_msg(ws, room,
            f"""
🎊━━━━━━━━━━━━━━━━━━🎊
   🏆 **إنجاز جديد!**
   
   👤 @{username}
   🎉 حقق إنجاز: المترحب
   ⭐ أول نجمة في المجموعة!
   
   ✨ استمر في التميز!
🎊━━━━━━━━━━━━━━━━━━🎊
            """
        )
    
    elif stars_count >= 5 and "helper" not in achievements:
        achievements.append("🤝 المساعد (5 نجوم)")
        await send_group_msg(ws, room, f"🎉 @{username} حقق إنجاز المساعد! (5 نجوم)")
    
    elif stars_count >= 10 and "friend" not in achievements:
        achievements.append("💝 الصديق (10 نجوم)")
        await send_group_msg(ws, room, f"🌟 @{username} حقق إنجاز الصديق! (10 نجوم)")
    
    elif stars_count >= 15 and "leader" not in achievements:
        achievements.append("👑 القائد (15 نجوم)")
        await send_group_msg(ws, room, f"👑 @{username} حقق إنجاز القائد! (15 نجوم)")
    
    elif stars_count >= 20 and "legend" not in achievements:
        achievements.append("🏆 الأسطورة (20 نجوم)")
        await send_group_msg(ws, room,
            f"""
🏆━━━━━━━━━━━━━━━━━━🏆
   ✨ **إنجاز أسطوري!**
   
   👑 @{username}
   🏆 حقق إنجاز: الأسطورة
   💎 20 نجمة ذهبية!
   
   🌟 أنت مثال للإيجابية!
🏆━━━━━━━━━━━━━━━━━━🏆
            """
        )


# أضف في قسم الألعاب الجديدة
NICE_FEATURES = {
    "wishes": [
        "🎋 أمنية اليوم: كن لطيفاً مع الجميع!",
        "🌟 أمنية اليوم: قدم مجاملة لشخص ما!",
        "💫 أمنية اليوم: شارك ابتسامة!",
        "✨ أمنية اليوم: ساعد شخصاً يحتاج مساعدة!",
        "🎁 أمنية اليوم: كن كريماً اليوم!",
        "🌈 أمنية اليوم: انشر الطاقة الإيجابية!",
        "🌸 أمنية اليوم: أعطِ مجاملة صادقة!",
        "🌠 أمنية اليوم: كن مصدر إلهام للآخرين!",
        "🌻 أمنية اليوم: عبر عن امتنانك!",
        "⭐ أمنية اليوم: امنح الثقة لشخص ما!"
    ],
    "compliments": [
        "🌸 أنت شخص رائع!",
        "✨ لديك قلب جميل!",
        "🌟 روحك مشرقة كالشمس!",
        "💖 ضحكتك تبهج القلوب!",
        "🌷 حضورك يجعل المكان أجمل!",
        "🎀 أنت مصدر إلهام للجميع!",
        "🌺 كلماتك تلامس القلب!",
        "💎 شخصيتك ثمينة كالماس!",
        "🌼 طاقتك الإيجابية معدية!",
        "🦋 أنت فراشة تزين حياتنا!"
    ],
    "quotes": [
        "💫 'أجمل الأشياء لا تُرى بالعين بل تُحس بالقلب'",
        "✨ 'النجاح يبدأ عند الخروج من منطقة الراحة'",
        "🌟 'لا تنتظر اللحظة المناسبة، اصنعها'",
        "🌻 'السعادة قرار، لا تنتظرها، اخترها'",
        "🕊️ 'السلام الداخلي يبدأ بقبول الذات'",
        "🌈 'بعد كل عاصفة تشرق الشمس'",
        "🌸 'الحياة قصيرة، عشها بلطف'",
        "🌠 'الحلم لا ينتهي عندما تستيقظ، بل يبدأ'",
        "💖 'أجمل الكلمات هي تلك التي تُقال من القلب'",
        "⭐ 'أنت أقوى مما تعتقد'"
    ]
}

# أضف في الألعاب الجديدة
DAILY_WISH_GAMES = {}

async def handle_nice_commands(ws, data, bot_username, is_silent):
    """أوامر جميلة وجذابة للمستخدمين"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمنية اليوم
    if msg == "أمنية":
        if frm in DAILY_WISH_GAMES:
            last_wish = DAILY_WISH_GAMES[frm]
            if time.time() - last_wish < 86400:  # 24 ساعة
                remaining = 86400 - (time.time() - last_wish)
                hours = remaining // 3600
                minutes = (remaining % 3600) // 60
                await send_group_msg(ws, room, 
                    f"⏳ @{frm} يمكنك طلب أمنية جديدة بعد:\n"
                    f"{int(hours)} ساعة و {int(minutes)} دقيقة"
                )
                return
        
        wish = random.choice(NICE_FEATURES["wishes"])
        DAILY_WISH_GAMES[frm] = time.time()
        
        response = f"""
🌸━━━━━━━━━━━━━━━━━━🌸
   💫 **أمنية اليوم** 💫
   
   @{frm} 
   {wish}
   
   ✨ هذه أمنيتك الخاصة لليوم!
   🌟 حاول تحقيقها بنفسك!
🌸━━━━━━━━━━━━━━━━━━🌸
        """
        await send_group_msg(ws, room, response)
    
    # مجاملة عشوائية
    elif msg == "مجاملة":
        target = random.choice(await get_room_users(ws, room))
        if target and target != bot_username:
            compliment = random.choice(NICE_FEATURES["compliments"])
            await send_group_msg(ws, room,
                f"""
💝━━━━━━━━━━━━━━━━━━💝
   ✨ **مجاملة عشوائية** ✨
   
   @{target}
   {compliment}
   
   🤗 من @{frm}
   💖 شارك المحبة!
💝━━━━━━━━━━━━━━━━━━💝
                """
            )
    
    # اقتباس اليوم
    elif msg == "اقتباس":
        quote = random.choice(NICE_FEATURES["quotes"])
        await send_group_msg(ws, room,
            f"""
📜━━━━━━━━━━━━━━━━━━📜
   💭 **اقتباس اليوم** 💭
   
   {quote}
   
   📖 من @{frm}
   🌟 فكر إيجابي!
📜━━━━━━━━━━━━━━━━━━📜
            """
        )
    
    # شكر شخص
    elif msg.startswith("شكرا @"):
        try:
            target = msg.split("@")[1].strip()
            thanks_messages = [
                f"🌹 @{target} شكراً لك على كل شيء!",
                f"✨ @{target} نقدر وجودك معنا!",
                f"💝 @{target} شكراً على قلبك الطيب!",
                f"🌸 @{target} شكراً لكونك أنت!",
                f"🌟 @{target} شكراً لمساعدتك الدائمة!"
            ]
            await send_group_msg(ws, room, 
                f"من @{frm}:\n{random.choice(thanks_messages)}"
            )
        except:
            pass
    
    # طاقة إيجابية
    elif msg == "طاقة":
        energy_messages = [
            f"⚡ @{frm} يرسل طاقة إيجابية للجميع! 🌈",
            f"✨ @{frm} ينشر الإيجابية في الغرفة! 💫",
            f"🌟 @{frm} يشحن الغرفة بالطاقة الجيدة! 🎇",
            f"💥 @{frm} يطلق موجة من الإيجابية! 🌊",
            f"🌞 @{frm} يشع نوراً وإيجابية! ☀️"
        ]
        await send_group_msg(ws, room, random.choice(energy_messages))
    
    # ترحيب خاص
    elif msg.startswith("اهلا @"):
        try:
            target = msg.split("@")[1].strip()
            welcome_types = [
                f"""
🎀━━━━━━━━━━━━━━━━━━🎀
   💐 أهلاً وسهلاً
   👋 @{target}
   🏠 نورت الغرفة
   ✨ من @{frm}
🎀━━━━━━━━━━━━━━━━━━🎀
                """,
                f"""
🌺━━━━━━━━━━━━━━━━━━🌺
   🌟 أهلًا بك
   💫 @{target}
   🏡 سعداء بوجودك
   💖 من @{frm}
🌺━━━━━━━━━━━━━━━━━━🌺
                """
            ]
            await send_group_msg(ws, room, random.choice(welcome_types))
        except:
            pass

# أضف في الثوابت
INVITE_SYSTEM = {
    "rewards": {
        "invite_1": {"points": 100, "name": "المدعو الأول"},
        "invite_5": {"points": 500, "name": "مدعو الخمسة"},
        "invite_10": {"points": 1000, "name": "مدعو العشرة"},
        "invite_20": {"points": 2000, "name": "مدعو العشرين"}
    },
    "invite_codes": {}  # {code: {"creator": "", "uses": 0, "reward": 50}}
}

USER_INVITES = {}  # {username: {"invited": [], "codes": []}}

async def handle_invite_system(ws, data, bot_username, is_silent):
    """نظام الدعوات والهدايا"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # إنشاء دعوة
    if msg == "دعوة":
        if frm not in USER_INVITES:
            USER_INVITES[frm] = {"invited": [], "codes": []}
        
        # إنشاء كود فريد
        invite_code = gen_random_str(8).upper()
        INVITE_SYSTEM["invite_codes"][invite_code] = {
            "creator": frm,
            "uses": 0,
            "reward": 100,
            "created": time.time()
        }
        
        USER_INVITES[frm]["codes"].append(invite_code)
        
        await send_group_msg(ws, room,
            f"""
🎫━━━━━━━━━━━━━━━━━━🎫
   📨 **دعوة خاصة** 📨
   
   👤 @{frm}
   🔑 كود الدعوة: {invite_code}
   💰 المكافأة: 100 نقطة
   
   📋 **طريقة الاستخدام:**
   1. أرسل الكود للصديق
   2. يدخل للغرفة
   3. يكتب 'قبول {invite_code}'
   4. يحصل على 100 نقطة!
🎫━━━━━━━━━━━━━━━━━━🎫
            """
        )
    
    # قبول دعوة
    elif msg.startswith("قبول "):
        try:
            code = msg.split(" ", 1)[1].strip().upper()
            
            if code not in INVITE_SYSTEM["invite_codes"]:
                await send_group_msg(ws, room, "⚠️ كود الدعوة غير صحيح أو منتهي!")
                return
            
            invite_data = INVITE_SYSTEM["invite_codes"][code]
            
            if frm == invite_data["creator"]:
                await send_group_msg(ws, room, "⚠️ لا يمكنك استخدام دعوتك الخاصة!")
                return
            
            if frm in USER_INVITES.get(invite_data["creator"], {}).get("invited", []):
                await send_group_msg(ws, room, "⚠️ لقد استخدمت هذه الدعوة مسبقاً!")
                return
            
            # منح المكافآت
            # للمدعو
            update_user_points(frm, invite_data["reward"], "invite_received")
            
            # للمدعو
            if invite_data["creator"] not in USER_INVITES:
                USER_INVITES[invite_data["creator"]] = {"invited": [], "codes": []}
            
            USER_INVITES[invite_data["creator"]]["invited"].append(frm)
            invite_reward = 50  # مكافأة للمدعو
            update_user_points(invite_data["creator"], invite_reward, "invite_sent")
            
            # تحديث استخدامات الكود
            invite_data["uses"] += 1
            
            await send_group_msg(ws, room,
                f"""
🎉━━━━━━━━━━━━━━━━━━🎉
   ✅ **دعوة مقبولة** ✅
   
   👥 المدعو: @{frm}
   🤝 المدعو: @{invite_data['creator']}
   
   💰 **المكافآت:**
   ├─ @{frm}: +{invite_data['reward']} نقطة
   └─ @{invite_data['creator']}: +{invite_reward} نقطة
   
   🤗 شكراً للتفاعل!
🎉━━━━━━━━━━━━━━━━━━🎉
                """
            )
            
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: قبول [كود الدعوة]")
    
    # دعواتي
    elif msg == "دعواتي":
        if frm not in USER_INVITES:
            USER_INVITES[frm] = {"invited": [], "codes": []}
        
        invited_count = len(USER_INVITES[frm]["invited"])
        codes_count = len(USER_INVITES[frm]["codes"])
        
        await send_group_msg(ws, room,
            f"""
📊━━━━━━━━━━━━━━━━━━📊
   📨 **إحصائيات دعواتك**
   
   👤 @{frm}
   
   📈 **الأرقام:**
   ├─ 👥 عدد المدعوين: {invited_count}
   ├─ 🔑 عدد الأكواد: {codes_count}
   └─ 💰 إجمالي الأرباح: {invited_count * 50}
   
   🎯 **الإنجازات:**
   {await get_invite_achievements(frm)}
📊━━━━━━━━━━━━━━━━━━📊
            """
        )

async def get_invite_achievements(username):
    """الحصول على إنجازات الدعوات"""
    if username not in USER_INVITES:
        return "لا توجد إنجازات بعد"
    
    invited_count = len(USER_INVITES[username]["invited"])
    achievements = []
    
    if invited_count >= 1:
        achievements.append("🎯 المدعو الأول (+100 نقطة)")
    if invited_count >= 5:
        achievements.append("🌟 مدعو الخمسة (+500 نقطة)")
    if invited_count >= 10:
        achievements.append("💎 مدعو العشرة (+1000 نقطة)")
    if invited_count >= 20:
        achievements.append("👑 مدعو العشرين (+2000 نقطة)")
    
    return "\n".join(achievements) if achievements else "لا توجد إنجازات بعد"


async def handle_premium_master_commands(ws, data, bot_username, is_silent):
    """أوامر خاصة بالماسترين مميزة"""
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر
    if not await is_room_master(frm, bot_username, room):
        return
    
    # تصميم جميل للغرفة
    if msg == "تصميم الغرفة":
        await send_group_msg(ws, room,
            f"""
🎨━━━━━━━━━━━━━━━━━━━━🎨
   🏰 **تصميم الغرفة** 🏰
   
   👑 بواسطة: @{frm}
   🏠 الغرفة: {room}
   
   ✨ **المميزات:**
   ├─ 🎭 خلفية فاخرة
   ├─ 💫 إضاءة راقية
   ├─ 🌟 إيموجيات مميزة
   ├─ 🎵 موسيقى خلفية
   └─ 🎆 مؤثرات خاصة
   
   💖 تم تزيين الغرفة!
🎨━━━━━━━━━━━━━━━━━━━━🎨
            """
        )
    
    # إعلان مميز
    elif msg.startswith("إعلان@"):
        try:
            announcement = msg.split("@", 1)[1]
            await send_group_msg(ws, room,
                f"""
📢━━━━━━━━━━━━━━━━━━━━📢
   🎊 **إعلان خاص** 🎊
   
   👑 من الماستر: @{frm}
   
   💬 {announcement}
   
   ⭐ شكراً لانتباهكم!
📢━━━━━━━━━━━━━━━━━━━━📢
                """
            )
        except:
            pass
    
    # مكافأة جماعية
    elif msg.startswith("مكافأة@"):
        try:
            points = int(msg.split("@")[1])
            if points > 0 and points <= 1000:
                users = await get_active_users(ws, room)
                users = [u for u in users if u != bot_username]
                
                for user in users:
                    update_user_points(user, points, "master_reward")
                
                await send_group_msg(ws, room,
                    f"""
🎁━━━━━━━━━━━━━━━━━━━━🎁
   💰 **مكافأة جماعية** 💰
   
   👑 من الماستر: @{frm}
   
   ✨ المكافأة: +{points} نقطة
   👥 عدد المستفيدين: {len(users)}
   
   💖 شكراً للجميع!
🎁━━━━━━━━━━━━━━━━━━━━🎁
                    """
                )
        except:
            pass
    
    # إحصائيات متقدمة
    elif msg == "إحصائيات متقدمة":
        users = await get_active_users(ws, room)
        active_users = len(users)
        bot_users = len([u for u in users if u in SUB_BOTS])
        normal_users = active_users - bot_users
        
        await send_group_msg(ws, room,
            f"""
📊━━━━━━━━━━━━━━━━━━━━📊
   📈 **إحصائيات متقدمة** 📈
   
   🏠 الغرفة: {room}
   👑 الماستر: @{frm}
   
   👥 **المستخدمين:**
   ├─ 👤 المستخدمون: {normal_users}
   ├─ 🤖 البوتات: {bot_users}
   └─ 📊 الإجمالي: {active_users}
   
   ⏰ **النشاط:**
   ├─ 🕐 آخر ساعة: {random.randint(5, 20)}
   ├─ 📅 اليوم: {random.randint(20, 50)}
   └─ 📈 الإسبوع: {random.randint(100, 300)}
   
   🌟 شكراً للإدارة!
📊━━━━━━━━━━━━━━━━━━━━📊
            """
        )



# ============== قسم لعبة الشركات ==============

COMPANY_GAMES = {}  # {username: company_data}

class Company:
    def __init__(self, owner):
        self.owner = owner
        self.name = f"شركة {owner}"
        self.capital = 10000
        self.branches = {
            "main": {
                "type": "factory",
                "workers": [],
                "level": 1,
                "income": 0
            }
        }
        self.employees = []
        self.total_income = 0
        self.total_expenses = 0
        self.last_salary_date = time.time()
        self.creation_date = time.time()
        self.level = 1
        self.reputation = 0
        self.technology_level = 1
        self.marketing_level = 1
        
    def add_employee(self, employee_type, name):
        """توظيف موظف جديد"""
        employee = {
            "name": name,
            "type": employee_type,
            "salary": EMPLOYEE_SYSTEM["types"][employee_type]["salary"],
            "skill": EMPLOYEE_SYSTEM["types"][employee_type]["skill"],
            "hired_date": time.time(),
            "satisfaction": 100,
            "productivity": 100
        }
        self.employees.append(employee)
        return employee
    
    def calculate_daily_income(self):
        """حساب الدخل اليومي"""
        income = 0
        
        # دخل الفروع
        for branch, data in self.branches.items():
            base_income = COMPANY_GAME["branch_types"][data["type"]]["daily_income"]
            level_multiplier = data["level"] * 0.2 + 1
            income += base_income * level_multiplier
        
        # تأثير الموظفين
        for employee in self.employees:
            skill_multiplier = COMPANY_GAME["worker_skills"][employee["skill"]]
            satisfaction_multiplier = employee["satisfaction"] / 100
            income *= (1 + (skill_multiplier * satisfaction_multiplier * 0.1))
        
        # تأثير التسويق والتكنولوجيا
        income *= (1 + (self.marketing_level * 0.15))
        income *= (1 + (self.technology_level * 0.1))
        
        return int(income)
    
    def pay_salaries(self):
        """دفع رواتب الموظفين"""
        total_salary = 0
        for employee in self.employees:
            total_salary += employee["salary"]
        
        if self.capital >= total_salary:
            self.capital -= total_salary
            self.total_expenses += total_salary
            
            # زيادة رضا الموظفين عند دفع الرواتب في الوقت
            for employee in self.employees:
                employee["satisfaction"] = min(100, employee["satisfaction"] + 10)
            
            self.last_salary_date = time.time()
            return True, total_salary
        else:
            # خفض رضا الموظفين عند عدم دفع الرواتب
            for employee in self.employees:
                employee["satisfaction"] = max(0, employee["satisfaction"] - 20)
            return False, total_salary
    
    def develop_company(self, development_type):
        """تطوير الشركة"""
        cost = COMPANY_GAME["development_costs"][development_type]
        
        if self.capital >= cost:
            self.capital -= cost
            
            if development_type == "technology":
                self.technology_level += 1
            elif development_type == "marketing":
                self.marketing_level += 1
            elif development_type == "training":
                # تحسين مهارات الموظفين
                for employee in self.employees:
                    if employee["skill"] == "beginner":
                        employee["skill"] = "experienced"
                    elif employee["skill"] == "experienced":
                        employee["skill"] = "expert"
            elif development_type == "expansion":
                self.level += 1
            
            return True, development_type
        return False, development_type
    
    def add_branch(self, branch_type):
        """إضافة فرع جديد"""
        cost = COMPANY_GAME["branch_types"][branch_type]["cost"]
        
        if self.capital >= cost:
            self.capital -= cost
            branch_id = f"branch_{len(self.branches) + 1}"
            self.branches[branch_id] = {
                "type": branch_type,
                "workers": [],
                "level": 1,
                "income": COMPANY_GAME["branch_types"][branch_type]["daily_income"]
            }
            return True, branch_type
        return False, branch_type

async def handle_company_game(ws, data, bot_username, is_silent):
    """معالجة لعبة الشركات"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # بدء اللعبة
    if msg == "شركتي":
        if frm not in COMPANY_GAMES:
            COMPANY_GAMES[frm] = Company(frm)
            company = COMPANY_GAMES[frm]
            
            welcome_msg = f"""
🏢 **مبروك! لقد أسست شركتك الخاصة** 🎉

📋 **معلومات الشركة:**
• 👑 المالك: @{frm}
• 🏢 الاسم: {company.name}
• 💰 رأس المال: {company.capital:,} نقطة
• 📊 المستوى: {company.level}
• 👥 الموظفين: {len(company.employees)}/{company.level * 10}
• 🏬 الفروع: {len(company.branches)}

🎯 **الأوامر المتاحة:**
1️⃣ `توظيف [نوع] [اسم]` - تعيين موظف
2️⃣ `تسريح [اسم]` - فصل موظف
3️⃣ `رواتب` - دفع الرواتب
4️⃣ `تطوير [نوع]` - تطوير الشركة
5️⃣ `فرع [نوع]` - افتتاح فرع جديد
6️⃣ `إحصائيات` - تقرير مفصل
            """
            await send_group_msg(ws, room, welcome_msg)
        else:
            company = COMPANY_GAMES[frm]
            await show_company_status(ws, room, company)
    
    # توظيف موظف
    elif msg.startswith("توظيف "):
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بإنشاء شركتك أولاً! اكتب `شركتي`")
            return
        
        company = COMPANY_GAMES[frm]
        
        try:
            parts = msg.split()
            if len(parts) >= 3:
                emp_type = parts[1]
                emp_name = " ".join(parts[2:])
                
                emp_types = ["0", "1", "2", "3"]
                if emp_type not in emp_types:
                    await send_group_msg(ws, room, "⚠️ أنواع الموظفين:\n0-عامل (200)\n1-موظف مبيعات (300)\n2-باحث (500)\n3-مدير (800)")
                    return
                
                if len(company.employees) >= company.level * 10:
                    await send_group_msg(ws, room, f"⚠️ وصلت للحد الأقصى للموظفين ({company.level * 10})")
                    return
                
                employee = company.add_employee(int(emp_type), emp_name)
                emp_info = EMPLOYEE_SYSTEM["types"][int(emp_type)]
                
                await send_group_msg(ws, room, 
                    f"✅ تم توظيف {emp_info['name']} جديد!\n"
                    f"📛 الاسم: {emp_name}\n"
                    f"💰 الراتب: {employee['salary']} نقطة/يوم\n"
                    f"🎯 المهارة: {employee['skill']}\n"
                    f"👥 إجمالي الموظفين: {len(company.employees)}"
                )
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في التوظيف: {str(e)}")
    
    # دفع الرواتب
    elif msg == "رواتب":
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ ليس لديك شركة!")
            return
        
        company = COMPANY_GAMES[frm]
        
        # التحقق من مرور 24 ساعة
        current_time = time.time()
        if current_time - company.last_salary_date < 86400:  # 24 ساعة
            remaining = 86400 - (current_time - company.last_salary_date)
            hours = int(remaining // 3600)
            minutes = int((remaining % 3600) // 60)
            await send_group_msg(ws, room, 
                f"⏰ لم يحن وقت دفع الرواتب!\n"
                f"⏳ المتبقي: {hours} ساعة و {minutes} دقيقة"
            )
            return
        
        success, total = company.pay_salaries()
        
        if success:
            await send_group_msg(ws, room,
                f"✅ تم دفع رواتب الموظفين!\n"
                f"💰 المبلغ: {total:,} نقطة\n"
                f"💼 رأس المال المتبقي: {company.capital:,} نقطة\n"
                f"📈 رضا الموظفين: ↗️ متزايد"
            )
        else:
            await send_group_msg(ws, room,
                f"❌ فشل في دفع الرواتب!\n"
                f"💸 المطلوب: {total:,} نقطة\n"
                f"💼 المتوفر: {company.capital:,} نقطة\n"
                f"📉 رضا الموظفين: ↘️ متناقص\n"
                f"⚠️ سيغادر الموظفون إذا استمرت المشكلة!"
            )
    
    # تطوير الشركة
    elif msg.startswith("تطوير "):
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ ليس لديك شركة!")
            return
        
        company = COMPANY_GAMES[frm]
        dev_type = msg.split()[1].strip()
        
        dev_types = ["technology", "marketing", "training", "expansion"]
        if dev_type not in dev_types:
            await send_group_msg(ws, room, 
                f"⚠️ أنواع التطوير:\n"
                f"• technology - تطوير التكنولوجيا (+10% دخل)\n"
                f"• marketing - التسويق (+15% دخل)\n"
                f"• training - تدريب الموظفين (رفع المهارات)\n"
                f"• expansion - توسعة الشركة (زيادة الحد الأقصى للموظفين)"
            )
            return
        
        success, result = company.develop_company(dev_type)
        
        if success:
            bonus = ""
            if dev_type == "technology":
                bonus = f"📱 مستوى التكنولوجيا: {company.technology_level}"
            elif dev_type == "marketing":
                bonus = f"📣 مستوى التسويق: {company.marketing_level}"
            elif dev_type == "training":
                bonus = "👨‍🏫 تم رفع مهارات جميع الموظفين!"
            elif dev_type == "expansion":
                bonus = f"🏢 مستوى الشركة: {company.level}"
            
            await send_group_msg(ws, room,
                f"✅ تم تطوير {dev_type} بنجاح!\n"
                f"💰 التكلفة: {COMPANY_GAME['development_costs'][dev_type]:,} نقطة\n"
                f"💼 رأس المال المتبقي: {company.capital:,} نقطة\n"
                f"{bonus}"
            )
        else:
            await send_group_msg(ws, room,
                f"❌ فشل في التطوير!\n"
                f"💸 المطلوب: {COMPANY_GAME['development_costs'][dev_type]:,} نقطة\n"
                f"💼 المتوفر: {company.capital:,} نقطة"
            )
    
    # افتتاح فرع جديد
    elif msg.startswith("فرع "):
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ ليس لديك شركة!")
            return
        
        company = COMPANY_GAMES[frm]
        branch_type = msg.split()[1].strip()
        
        branch_types = ["factory", "store", "office", "warehouse"]
        if branch_type not in branch_types:
            await send_group_msg(ws, room,
                f"⚠️ أنواع الفروع:\n"
                f"• factory - مصنع (20,000) - دخل: 5,000/يوم\n"
                f"• store - متجر (15,000) - دخل: 3,000/يوم\n"
                f"• office - مكتب (10,000) - دخل: 2,000/يوم\n"
                f"• warehouse - مستودع (8,000) - دخل: 1,500/يوم"
            )
            return
        
        success, result = company.add_branch(branch_type)
        
        if success:
            branch_info = COMPANY_GAME["branch_types"][branch_type]
            await send_group_msg(ws, room,
                f"🎉 تم افتتاح فرع {branch_type} جديد!\n"
                f"💰 التكلفة: {branch_info['cost']:,} نقطة\n"
                f"📈 الدخل اليومي: {branch_info['daily_income']:,} نقطة\n"
                f"👥 السعة: {branch_info['workers']} موظف\n"
                f"🏬 إجمالي الفروع: {len(company.branches)}"
            )
        else:
            await send_group_msg(ws, room,
                f"❌ فشل في افتتاح الفرع!\n"
                f"💸 المطلوب: {COMPANY_GAME['branch_types'][branch_type]['cost']:,} نقطة\n"
                f"💼 المتوفر: {company.capital:,} نقطة"
            )
    
    # إحصائيات الشركة
    elif msg == "إحصائيات":
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ ليس لديك شركة!")
            return
        
        company = COMPANY_GAMES[frm]
        
        # حساب الدخل اليومي
        daily_income = company.calculate_daily_income()
        
        # حساب إجمالي الرواتب
        total_salaries = sum(emp["salary"] for emp in company.employees)
        
        # حساب صافي الربح
        net_profit = daily_income - total_salaries
        
        stats_msg = f"""
📊 **تقرير أداء شركة @{frm}** 📈

━━━━━━━━━━━━━━━━━━━━
💰 **المالية:**
├─ رأس المال: {company.capital:,} نقطة
├─ الدخل اليومي: {daily_income:,} نقطة
├─ إجمالي الرواتب: {total_salaries:,} نقطة
└─ صافي الربح: {net_profit:,} نقطة

👥 **الموارد البشرية:**
├─ عدد الموظفين: {len(company.employees)}
├─ متوسط الرضا: {sum(emp['satisfaction'] for emp in company.employees)//len(company.employees) if company.employees else 0}%
└─ متوسط المهارة: {sum(1 for emp in company.employees if emp['skill'] in ['expert', 'manager'])}

🏢 **البنية التحتية:**
├─ عدد الفروع: {len(company.branches)}
├─ مستوى الشركة: {company.level}
├─ مستوى التكنولوجيا: {company.technology_level}
└─ مستوى التسويق: {company.marketing_level}

⏰ **المقبل:**
└─ الرواتب القادمة: بعد {24 - int((time.time() - company.last_salary_date)//3600)} ساعة
━━━━━━━━━━━━━━━━━━━━
🎯 **نصيحة:** {get_company_advice(company)}
        """
        
        await send_group_msg(ws, room, stats_msg)

async def show_company_status(ws, room, company):
    """عرض حالة الشركة"""
    status_msg = f"""
🏢 **حالة شركة {company.name}**

━━━━━━━━━━━━━━━━━━━━
📊 **المعلومات الأساسية:**
├─ 💰 رأس المال: {company.capital:,} نقطة
├─ 🏢 المستوى: {company.level}
├─ 👥 الموظفين: {len(company.employees)}/{company.level * 10}
├─ 🏬 الفروع: {len(company.branches)}
├─ 📱 التكنولوجيا: {company.technology_level}
└─ 📣 التسويق: {company.marketing_level}

📈 **الأداء اليومي المتوقع:**
└─ 💰 صافي الربح: {company.calculate_daily_income() - sum(emp['salary'] for emp in company.employees):,} نقطة

⏰ **الوقت للرواتب:**
└─ ⏳ باقي {24 - int((time.time() - company.last_salary_date)//3600)} ساعة
━━━━━━━━━━━━━━━━━━━━
    """
    
    await send_group_msg(ws, room, status_msg)

def get_company_advice(company):
    """إعطاء نصائح للشركة"""
    advice = ""
    
    if len(company.employees) == 0:
        advice = "💡 يجب توظيف موظفين لبدء الإنتاج!"
    elif company.capital < 1000:
        advice = "💡 رأس المال منخفض، حاول تقليل النفقات!"
    elif company.technology_level < 3:
        advice = "💡 استثمر في التكنولوجيا لزيادة الإنتاجية!"
    elif len(company.branches) < 3:
        advice = "💡 افتح فروعاً جديدة لزيادة الدخل!"
    else:
        advice = "💡 شركتك ممتازة! يمكنك المنافسة مع لاعبين آخرين!"
    
    return advice

# نظام المنافسة بين الشركات
async def handle_company_competition(ws, data, bot_username, is_silent):
    """معالجة المنافسة بين الشركات"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg.startswith("منافسة "):
        if frm not in COMPANY_GAMES:
            await send_group_msg(ws, room, "⚠️ ليس لديك شركة للمنافسة!")
            return
        
        target = msg.split()[1].replace("@", "").strip()
        
        if target not in COMPANY_GAMES:
            await send_group_msg(ws, room, f"⚠️ @{target} ليس لديه شركة!")
            return
        
        if target == frm:
            await send_group_msg(ws, room, "⚠️ لا يمكنك منافسة نفسك!")
            return
        
        company1 = COMPANY_GAMES[frm]
        company2 = COMPANY_GAMES[target]
        
        # حساب القوة التنافسية
        power1 = (company1.capital * 0.3 + 
                 len(company1.employees) * 100 + 
                 company1.technology_level * 500 + 
                 len(company1.branches) * 1000)
        
        power2 = (company2.capital * 0.3 + 
                 len(company2.employees) * 100 + 
                 company2.technology_level * 500 + 
                 len(company2.branches) * 1000)
        
        # حساب الفائز
        total_power = power1 + power2
        chance1 = power1 / total_power * 100
        
        if random.randint(1, 100) <= chance1:
            winner = frm
            loser = target
            winner_company = company1
            loser_company = company2
            
            # المكافأة والعقوبة
            reward = int(loser_company.capital * 0.1)
            winner_company.capital += reward
            loser_company.capital -= reward
            
            result_msg = f"""
🏆 **نتيجة المنافسة!** 🏆

🎯 @{winner} فاز على @{loser}
💰 الجائزة: {reward:,} نقطة

📊 **المقارنة:**
├─ @{winner}: {power1:,.0f} نقطة قوة
├─ @{loser}: {power2:,.0f} نقطة قوة
└─ فرصة الفوز: {chance1:.1f}%

💼 **النتائج:**
├─ @{winner}: +{reward:,} نقطة
└─ @{loser}: -{reward:,} نقطة
            """
        else:
            winner = target
            loser = frm
            winner_company = company2
            loser_company = company1
            
            reward = int(loser_company.capital * 0.1)
            winner_company.capital += reward
            loser_company.capital -= reward
            
            result_msg = f"""
🏆 **نتيجة المنافسة!** 🏆

🎯 @{winner} فاز على @{loser}
💰 الجائزة: {reward:,} نقطة

📊 **المقارنة:**
├─ @{winner}: {power2:,.0f} نقطة قوة
├─ @{loser}: {power1:,.0f} نقطة قوة
└─ فرصة الفوز: {100 - chance1:.1f}%

💼 **النتائج:**
├─ @{winner}: +{reward:,} نقطة
└─ @{loser}: -{reward:,} نقطة
            """
        
        await send_group_msg(ws, room, result_msg)


async def handle_real_estate_game(ws, data, bot_username, is_silent):
    """معالجة لعبة العقارات"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمر بدء لعبة العقارات
    if msg == "عقارات" or msg == "عقاري":
        if frm not in REAL_ESTATE_GAMES:
            REAL_ESTATE_GAMES[frm] = RealEstateEmpire(frm)
            empire = REAL_ESTATE_GAMES[frm]
            
            welcome_msg = f"""
🏢 **مبروك! لقد أسست إمبراطورية عقارية جديدة** 🎉

━━━━━━━━━━━━━━━━━━━━
📊 **معلومات إمبراطوريتك:**
• 👑 المالك: @{frm}
• 🏢 الاسم: {empire.name}
• 💰 رأس المال: {empire.capital:,} نقطة
• 📊 مستوى الخبرة: {empire.level}
• 🏠 العقارات: {len(empire.properties)} عقار
• 👥 الموظفين: {len(empire.employees)} موظف

━━━━━━━━━━━━━━━━━━━━
🎮 **الأوامر الرئيسية:**
1️⃣ `شراء عقار [رقم] [منطقة]` - شراء عقار جديد
2️⃣ `توظيف عقاري [رقم]` - توظيف موظف
3️⃣ `إيجارات` - تحصيل الإيجارات
4️⃣ `ترقية عقار [ID] [رقم]` - ترقية عقار
5️⃣ `بيع عقار [ID] [السعر]` - بيع عقار
6️⃣ `صيانة عقار [ID]` - صيانة عقار
7️⃣ `محفظتي العقارية` - عرض محفظتك
8️⃣ `سوق العقارات` - عرض السوق الحالي

━━━━━━━━━━━━━━━━━━━━
💡 **لرؤية المزيد من التفاصيل:**
ارسل `عقارات+` لعرض المزيد من الأوامر
"""
            await send_group_msg(ws, room, welcome_msg)
        else:
            empire = REAL_ESTATE_GAMES[frm]
            await show_empire_status(ws, room, empire)
        return
    
    # أمر شراء عقار
    elif msg.startswith("شراء عقار "):
        try:
            parts = msg.split()
            if len(parts) >= 4:
                property_num = parts[2]
                location = parts[3]
                
                if frm not in REAL_ESTATE_GAMES:
                    await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
                    return
                
                empire = REAL_ESTATE_GAMES[frm]
                success, result = empire.buy_property(property_num, location)
                await send_group_msg(ws, room, result)
            else:
                await send_group_msg(ws, room, "⚠️ استخدم: `شراء عقار [رقم] [منطقة]`")
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # أمر توظيف موظف
    elif msg.startswith("توظيف عقاري "):
        try:
            emp_num = msg.split()[2].strip()
            
            if frm not in REAL_ESTATE_GAMES:
                await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
                return
            
            empire = REAL_ESTATE_GAMES[frm]
            success, result = empire.hire_employee(emp_num)
            await send_group_msg(ws, room, result)
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: `توظيف عقاري [رقم]`")
    
    # أمر تحصيل الإيجارات
    elif msg == "إيجارات":
        if frm not in REAL_ESTATE_GAMES:
            await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
            return
        
        empire = REAL_ESTATE_GAMES[frm]
        success, result = empire.collect_rent()
        await send_group_msg(ws, room, result)
    
    # أمر ترقية عقار
    elif msg.startswith("ترقية عقار "):
        try:
            parts = msg.split()
            if len(parts) >= 3:
                property_id = parts[2]
                upgrade_num = parts[3] if len(parts) > 3 else "1"
                
                if frm not in REAL_ESTATE_GAMES:
                    await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
                    return
                
                empire = REAL_ESTATE_GAMES[frm]
                success, result = empire.upgrade_property(property_id, upgrade_num)
                await send_group_msg(ws, room, result)
            else:
                await send_group_msg(ws, room, "⚠️ استخدم: `ترقية عقار [ID] [رقم-الترقية]`")
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # أمر بيع عقار
    elif msg.startswith("بيع عقار "):
        try:
            parts = msg.split()
            if len(parts) >= 3:
                property_id = parts[2]
                asking_price = int(parts[3]) if len(parts) > 3 else None
                
                if frm not in REAL_ESTATE_GAMES:
                    await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
                    return
                
                empire = REAL_ESTATE_GAMES[frm]
                success, result = empire.sell_property(property_id, asking_price)
                await send_group_msg(ws, room, result)
            else:
                await send_group_msg(ws, room, "⚠️ استخدم: `بيع عقار [ID] [السعر-اختياري]`")
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # أمر صيانة عقار
    elif msg.startswith("صيانة عقار "):
        try:
            property_id = msg.split()[2].strip()
            
            if frm not in REAL_ESTATE_GAMES:
                await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
                return
            
            empire = REAL_ESTATE_GAMES[frm]
            success, result = empire.perform_maintenance(property_id)
            await send_group_msg(ws, room, result)
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: `صيانة عقار [ID]`")
    
    # أمر عرض المحفظة
    elif msg == "محفظتي العقارية":
        if frm not in REAL_ESTATE_GAMES:
            await send_group_msg(ws, room, "⚠️ يجب أن تبدأ بـ `عقارات` أولاً!")
            return
        
        empire = REAL_ESTATE_GAMES[frm]
        await show_empire_details(ws, room, empire)
    
    # أمر عرض السوق
    elif msg == "سوق العقارات":
        await show_real_estate_market(ws, room, frm)
    
    # أمر عرض التفاصيل الكاملة
    elif msg == "عقارات+":
        await show_real_estate_commands(ws, room)
    
    # تحديث حالة السوق
    elif msg == "تحديث السوق" and frm in REAL_ESTATE_GAMES:
        empire = REAL_ESTATE_GAMES[frm]
        empire.update_market_condition()
        market_msg = f"""
📊 **تحديث حالة سوق العقارات:**

🏙️ الحالة الحالية: {empire.market_condition}
📈 تأثير على الإيجارات: {REAL_ESTATE_GAME['market_events'][empire.market_condition]['rent_multiplier']}x

💡 **التأثير:**
• الإيجارات: {'⬆️ مرتفعة' if empire.market_condition == 'boom' else '⬇️ منخفضة' if empire.market_condition == 'recession' else '⚖️ مستقرة'}
• أسعار العقارات: {'📈 في ارتفاع' if empire.market_condition == 'boom' else '📉 في انخفاض' if empire.market_condition == 'recession' else '📊 مستقرة'}
"""
        await send_group_msg(ws, room, market_msg)



async def show_empire_status(ws, room, empire):
    """عرض حالة الإمبراطورية العقارية"""
    empire.update_portfolio()
    
    # تحديث حالة السوق
    empire.update_market_condition()
    
    status_msg = f"""
🏢 **حالة إمبراطورية @{empire.owner} العقارية**

━━━━━━━━━━━━━━━━━━━━
💰 **المالية:**
├─ رأس المال: {empire.capital:,} نقطة
├─ قيمة المحفظة: {empire.portfolio_value:,} نقطة
├─ صافي الثروة: {empire.net_worth:,} نقطة
├─ الدخل الشهري: {empire.monthly_income:,} نقطة
└─ المصاريف الشهرية: {empire.monthly_expenses:,} نقطة

🏠 **العقارات:**
├─ عدد العقارات: {len(empire.properties)} عقار
├─ أنواع العقارات: {len(set(p['type'] for p in empire.properties))} نوع
└─ إجمالي المستأجرين: {sum(p.get('tenants', 0) for p in empire.properties)} مستأجر

👥 **الموظفين:**
├─ عدد الموظفين: {len(empire.employees)} موظف
└─ المهارات: {', '.join(set(e['skill'] for e in empire.employees))}

📈 **التقدم:**
├─ مستوى الخبرة: {empire.level}
├─ النقاط: {empire.experience}
├─ السمعة: {empire.reputation}
└─ حالة السوق: {empire.market_condition}

⏰ **المقبل:**
└─ الإيجارات مستحقة بعد: {int((empire.rent_due_date - time.time()) // 86400)} يوم
━━━━━━━━━━━━━━━━━━━━
"""
    await send_group_msg(ws, room, status_msg)

async def show_empire_details(ws, room, empire):
    """عرض تفاصيل المحفظة العقارية"""
    if not empire.properties:
        await send_group_msg(ws, room, "📭 محفظتك العقارية فارغة حالياً!")
        return
    
    empire.update_portfolio()
    
    details_msg = f"""
📋 **محفظة عقارات @{empire.owner}**

━━━━━━━━━━━━━━━━━━━━
📊 **ملخص المحفظة:**
├─ إجمالي القيمة: {empire.portfolio_value:,} نقطة
├─ إجمالي الإيجارات: {empire.monthly_income:,} نقطة/شهر
├─ إجمالي الصيانة: {empire.monthly_expenses:,} نقطة/شهر
└─ صافي الدخل: {(empire.monthly_income - empire.monthly_expenses):,} نقطة/شهر

━━━━━━━━━━━━━━━━━━━━
🏠 **قائمة العقارات:** ({len(empire.properties)} عقار)
"""
    
    for i, prop in enumerate(empire.properties, 1):
        time_since_purchase = time.time() - prop['purchase_date']
        days_owned = int(time_since_purchase // 86400)
        
        details_msg += f"""
{i}. **{prop['name']}**
├─ 🆔 المعرف: {prop['id']}
├─ 📍 الموقع: {prop['location']}
├─ 🏷️ النوع: {prop['type']}
├─ 💰 القيمة الحالية: {prop['current_value']:,} نقطة
├─ 💵 الإيجار: {prop['rent']:,} نقطة/شهر
├─ 👥 المستأجرين: {prop.get('tenants', 0)} مستأجر
├─ 🛠️ الحالة: {prop['condition']}%
├─ ⏰ المدة: {days_owned} يوم
└─ ✨ التحسينات: {', '.join(prop['upgrades']) if prop['upgrades'] else 'لا يوجد'}
"""
    
    details_msg += """
━━━━━━━━━━━━━━━━━━━━
💡 **استخدم هذه الأوامر:**
• `بيع عقار [ID]` - بيع عقار محدد
• `صيانة عقار [ID]` - صيانة عقار
• `ترقية عقار [ID] [رقم]` - ترقية عقار
"""
    await send_group_msg(ws, room, details_msg)

async def show_real_estate_market(ws, room, username):
    """عرض سوق العقارات الحالي"""
    market_msg = """
🏙️ **سوق العقارات الحالي**

━━━━━━━━━━━━━━━━━━━━
📈 **العقارات المتاحة للشراء:**

"""
    
    for num, prop in REAL_ESTATE_GAME["properties"].items():
        market_msg += f"""
{num}. {prop['name']}
├─ 💰 السعر: {prop['price']:,} نقطة
├─ 💵 الإيجار المتوقع: {prop['rent']:,} نقطة/شهر
├─ 🛠️ صيانة: {prop['maintenance']:,} نقطة/شهر
└─ 🏷️ النوع: {prop['type']}
"""
    
    market_msg += """
━━━━━━━━━━━━━━━━━━━━
📍 **المناطق المتاحة:**

"""
    
    for loc_id, loc_info in REAL_ESTATE_GAME["locations"].items():
        market_msg += f"""
• **{loc_id}**
├─ مضاعف الإيجار: {loc_info['rent_multiplier']}x
└️ الطلب: {loc_info['demand']}
"""
    
    market_msg += """
━━━━━━━━━━━━━━━━━━━━
👥 **الموظفون المتاحون:**

"""
    
    for emp_num, emp_info in REAL_ESTATE_GAME["employees"].items():
        market_msg += f"""
{emp_num}. {emp_info['name']}
├─ 💰 الراتب: {emp_info['salary']:,} نقطة/شهر
└️ المهارة: {emp_info['skill']}
"""
    
    market_msg += """
━━━━━━━━━━━━━━━━━━━━
✨ **تحسينات العقارات:**

"""
    
    for up_num, up_info in REAL_ESTATE_GAME["upgrades"].items():
        market_msg += f"""
{up_num}. {up_info['name']}
├─ 💰 التكلفة: {up_info['cost_multiplier']*100}% من قيمة العقار
└️ الفائدة: {up_info['benefit']}
"""
    
    market_msg += """
━━━━━━━━━━━━━━━━━━━━
💡 **لبدء اللعبة:**
ارسل `عقارات` لإنشاء إمبراطوريتك العقارية!
"""
    
    await send_group_msg(ws, room, market_msg)

async def show_real_estate_commands(ws, room):
    """عرض جميع أوامر العقارات"""
    commands_msg = """
🎮 **قائمة أوامر العقارات الكاملة**

━━━━━━━━━━━━━━━━━━━━
🔹 **الأوامر الأساسية:**
├─ `عقارات` - بدء/عرض اللعبة
├─ `محفظتي العقارية` - عرض محفظتك
├─ `سوق العقارات` - عرض السوق
└─ `إيجارات` - تحصيل الإيجارات

🔹 **شراء وتوظيف:**
├─ `شراء عقار [رقم] [منطقة]` - شراء عقار
├─ `توظيف عقاري [رقم]` - توظيف موظف
└─ مثال: `شراء عقار 1 downtown`

🔹 **إدارة العقارات:**
├─ `ترقية عقار [ID] [رقم-الترقية]`
├─ `صيانة عقار [ID]`
├─ `بيع عقار [ID] [السعر-اختياري]`
└─ مثال: `ترقية عقار prop_12345 1`

🔹 **السوق والمعلومات:**
├─ `تحديث السوق` - تحديث حالة السوق
├─ `عقارات+` - هذه القائمة
└─ مثال: `تحديث السوق`

━━━━━━━━━━━━━━━━━━━━
📊 **أرقام العقارات:**
"""
    
    # إضافة قائمة العقارات المختصرة
    for num, prop in list(REAL_ESTATE_GAME["properties"].items())[:5]:
        commands_msg += f"{num}. {prop['name']} - {prop['price']:,} نقطة\n"
    
    commands_msg += """
━━━━━━━━━━━━━━━━━━━━
📍 **المناطق:**
"""
    
    for loc_id in REAL_ESTATE_GAME["locations"]:
        commands_msg += f"• {loc_id}\n"
    
    commands_msg += """
━━━━━━━━━━━━━━━━━━━━
👥 **أرقام الموظفين:**
"""
    
    for emp_num in REAL_ESTATE_GAME["employees"]:
        commands_msg += f"{emp_num}. {REAL_ESTATE_GAME['employees'][emp_num]['name']}\n"
    
    await send_group_msg(ws, room, commands_msg)

# أضف هذه الدوال مع دوال حفظ البيانات الأخرى
def save_real_estate_data():
    """حفظ بيانات العقارات"""
    try:
        real_estate_data = {}
        for username, empire in REAL_ESTATE_GAMES.items():
            real_estate_data[username] = {
                'owner': empire.owner,
                'capital': empire.capital,
                'properties': empire.properties,
                'employees': empire.employees,
                'experience': empire.experience,
                'level': empire.level,
                'reputation': empire.reputation,
                'market_condition': empire.market_condition,
                'last_rent_collection': empire.last_rent_collection,
                'rent_due_date': empire.rent_due_date
            }
        
        with open("real_estate_data.json", "w", encoding="utf-8") as f:
            json.dump(real_estate_data, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات العقارات")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات العقارات: {e}")

def load_real_estate_data():
    """تحميل بيانات العقارات"""
    global REAL_ESTATE_GAMES
    try:
        if os.path.exists("real_estate_data.json"):
            with open("real_estate_data.json", "r", encoding="utf-8") as f:
                data = json.load(f)
            
            for username, empire_data in data.items():
                empire = RealEstateEmpire(username)
                empire.capital = empire_data.get('capital', 20000)
                empire.properties = empire_data.get('properties', [])
                empire.employees = empire_data.get('employees', [])
                empire.experience = empire_data.get('experience', 0)
                empire.level = empire_data.get('level', 1)
                empire.reputation = empire_data.get('reputation', 0)
                empire.market_condition = empire_data.get('market_condition', 'stable')
                empire.last_rent_collection = empire_data.get('last_rent_collection', time.time())
                empire.rent_due_date = empire_data.get('rent_due_date', time.time() + 2592000)
                
                empire.update_portfolio()
                REAL_ESTATE_GAMES[username] = empire
            
            print(f"✅ تم تحميل بيانات {len(REAL_ESTATE_GAMES)} إمبراطورية عقارية")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات العقارات: {e}")


# أضف هذه الدالة للحفظ التلقائي
async def auto_save_real_estate():
    """الحفظ التلقائي لبيانات العقارات"""
    while True:
        await asyncio.sleep(300)  # كل 5 دقائق
        try:
            save_real_estate_data()
        except Exception as e:
            print(f"❌ خطأ في الحفظ التلقائي للعقارات: {e}")

async def cleanup_music_cache():
    """
    تنظيف الذاكرة المؤقتة للموسيقى
    """
    while True:
        try:
            await asyncio.sleep(3600)  # كل ساعة
            
            current_time = time.time()
            
            # تنظيف التخزين المؤقت
            keys_to_remove = []
            for key, value in MUSIC_CACHE.items():
                if current_time - value.get('timestamp', 0) > 3600:  # ساعة واحدة
                    keys_to_remove.append(key)
            
            for key in keys_to_remove:
                del MUSIC_CACHE[key]
            
            # تنظيف تبريد الموسيقى
            keys_to_remove = []
            for key, timestamp in MUSIC_COOLDOWN.items():
                if current_time - timestamp > 300:  # 5 دقائق
                    keys_to_remove.append(key)
            
            for key in keys_to_remove:
                del MUSIC_COOLDOWN[key]
            
            print("🧹 تم تنظيف ذاكرة الموسيقى المؤقتة")
            
        except Exception as e:
            print(f"❌ خطأ في تنظيف ذاكرة الموسيقى: {str(e)}")


async def handle_quick_play_command(ws, data, bot_username, is_silent):
    """
    معالجة أمر التشغيل السريع
    """
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمر التشغيل السريع
    if msg.startswith("سمعني "):
        search_query = msg[6:].strip()
        
        if not search_query:
            await send_group_msg(ws, room, "🎵 يرجى كتابة اسم الأغنية")
            return
        
        # التحقق من التبريد
        cooldown_key = f"quick_{room}_{frm}"
        if cooldown_key in MUSIC_COOLDOWN:
            if time.time() - MUSIC_COOLDOWN[cooldown_key] < 10:  # 10 ثواني بين الطلبات
                await send_group_msg(ws, room, "⏳ يرجى الانتظار قليلاً قبل طلب أغنية أخرى")
                return
        
        MUSIC_COOLDOWN[cooldown_key] = time.time()
        
        await send_group_msg(ws, room, f"🔍 @{frm} جاري البحث والتشغيل...")
        
        # البحث
        results = await search_music_enhanced(search_query)
        
        if not results:
            await send_group_msg(ws, room, f"❌ @{frm} لم أجد أغنية بهذا الاسم")
            return
        
        # اختيار أفضل نتيجة
        best_match = results[0]
        
        # التشغيل
        success = await play_music_in_room(ws, room, best_match, frm)
        
        if not success:
            # محاولة النتيجة الثانية
            if len(results) > 1:
                await send_group_msg(ws, room, "🔄 جربت أغنية أخرى...")
                success = await play_music_in_room(ws, room, results[1], frm)
        
        return


# أضف هذا في قسم الثوابت مع باقي الثوابت
JOBS_DATA = {
    "jobs": [
        {"name": "طبيب 👨‍⚕️", "salary": random.randint(8000, 15000)},
        {"name": "مهندس 👷‍♂️", "salary": random.randint(7000, 12000)},
        {"name": "معلم 👨‍🏫", "salary": random.randint(5000, 8000)},
        {"name": "مبرمج 💻", "salary": random.randint(6000, 10000)},
        {"name": "محاسب 🧮", "salary": random.randint(4000, 7000)},
        {"name": "شرطي 👮‍♂️", "salary": random.randint(4500, 7500)},
        {"name": "إطفائي 👨‍🚒", "salary": random.randint(5500, 8500)},
        {"name": "سائق 🚗", "salary": random.randint(3000, 6000)},
        {"name": "طباخ 👨‍🍳", "salary": random.randint(3500, 6500)},
        {"name": "نادل 🍽️", "salary": random.randint(2500, 5000)},
        {"name": "حلاق 💈", "salary": random.randint(3000, 5500)},
        {"name": "نجار 🔨", "salary": random.randint(4000, 7000)},
        {"name": "سباك 🔧", "salary": random.randint(3500, 6500)},
        {"name": "كهربائي ⚡", "salary": random.randint(4000, 7500)},
        {"name": "ميكانيكي 🛠️", "salary": random.randint(4500, 8000)},
        {"name": "رسام 🎨", "salary": random.randint(3000, 6000)},
        {"name": "موسيقي 🎵", "salary": random.randint(4000, 7000)},
        {"name": "لاعب كرة ⚽", "salary": random.randint(10000, 20000)},
        {"name": "مذيع 📺", "salary": random.randint(6000, 9000)},
        {"name": "صحفي 📰", "salary": random.randint(5000, 8000)},
        {"name": "محامي ⚖️", "salary": random.randint(8000, 13000)},
        {"name": "تاجر 🛒", "salary": random.randint(7000, 12000)},
        {"name": "فلاح 👨‍🌾", "salary": random.randint(3000, 6000)},
        {"name": "صياد 🎣", "salary": random.randint(4000, 7000)},
        {"name": "ممرض 👨‍⚕️", "salary": random.randint(4500, 7500)},
        {"name": "بيطري 🐶", "salary": random.randint(5000, 8000)},
        {"name": "دليل سياحي 🗺️", "salary": random.randint(4000, 7000)},
        {"name": "ساعي بريد 📦", "salary": random.randint(3500, 6000)},
        {"name": "عامل بناء 🏗️", "salary": random.randint(4000, 7000)},
        {"name": "بائع زهور 💐", "salary": random.randint(3000, 5500)},
        {"name": "صائغ ذهب 💎", "salary": random.randint(5000, 8500)},
        {"name": "مدرس رياضيات ➕", "salary": random.randint(5500, 9000)},
        {"name": "مدرس لغة 🅰️", "salary": random.randint(5000, 8000)},
        {"name": "مدرس علوم 🔬", "salary": random.randint(5500, 8500)},
        {"name": "سكرتير 📝", "salary": random.randint(4000, 7000)},
        {"name": "حارس أمن 🛡️", "salary": random.randint(3500, 6500)},
        {"name": "سائق شاحنة 🚚", "salary": random.randint(4500, 7500)},
        {"name": "طيار ✈️", "salary": random.randint(15000, 25000)},
        {"name": "بحار 🚢", "salary": random.randint(6000, 10000)},
        {"name": "تاجر سيارات 🚘", "salary": random.randint(7000, 12000)},
        {"name": "مطور ويب 🌐", "salary": random.randint(8000, 14000)},
        {"name": "مصمم جرافيك 🎨", "salary": random.randint(5000, 9000)},
        {"name": "خبير أمن سيبراني 🛡️", "salary": random.randint(10000, 18000)},
        {"name": "عالم بيانات 📊", "salary": random.randint(9000, 16000)},
        {"name": "مهندس برمجيات 💾", "salary": random.randint(8000, 15000)},
        {"name": "كاتب ✍️", "salary": random.randint(4000, 8000)},
        {"name": "مترجم 🌍", "salary": random.randint(5000, 9000)},
        {"name": "مدير مشاريع 📋", "salary": random.randint(9000, 16000)},
        {"name": "مسوق رقمي 📱", "salary": random.randint(6000, 11000)},
        {"name": "مدير مالي 💰", "salary": random.randint(10000, 20000)}
    ],
    "salary_cooldown": 300,  # 5 دقائق
    "promotion_bonus": 500,
    "min_salary": 2000,
    "max_salary": 25000
}

# نظام المستخدمين للرواتب
USER_JOBS = {}  # {username: {"job": job_name, "salary": salary, "last_salary": timestamp, "level": 1, "xp": 0}}

# أضف في GAME_POINTS
GAME_POINTS["salary"] = {
    "cooldown": 300,
    "promotion_bonus": 500,
    "max_level": 10,
    "xp_per_salary": 10
}

# دالة الحصول على وظيفة عشوائية
def get_random_job():
    job = random.choice(JOBS_DATA["jobs"])
    return {
        "name": job["name"],
        "salary": job["salary"],
        "emoji": job["name"].split()[-1]  # أخذ الإيموجي الأخير
    }

async def handle_salary_game(ws, data, bot_username, is_silent):
    """لعبة الرواتب والوظائف"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمر الحصول على راتب
    if msg == "راتب":
        current_time = time.time()
        
        # التحقق من وجود المستخدم في النظام
        if frm not in USER_JOBS:
            # الحصول على وظيفة عشوائية للمرة الأولى
            job = get_random_job()
            USER_JOBS[frm] = {
                "job": job["name"],
                "salary": job["salary"],
                "last_salary": current_time,
                "level": 1,
                "xp": 0,
                "total_earned": 0,
                "days_worked": 1
            }
            
            # إعطاء الراتب الأول
            salary_amount = job["salary"]
            new_points = update_user_points(frm, salary_amount, "salary")
            USER_JOBS[frm]["total_earned"] = salary_amount
            
            # إرسال رسالة الترحيب مع الوظيفة الأولى
            salary_msg = f"""
💰 **أهلاً بك في نظام الرواتب!** 💰

━━━━━━━━━━━━━━━━━━━━
🎉 **مبروك! لقد حصلت على وظيفتك الأولى:**
🏢 الوظيفة: {job["name"]}
💸 الراتب: {salary_amount:,} 💵
📊 المستوى: 1
⭐ الخبرة: 0/100

━━━━━━━━━━━━━━━━━━━━
💡 **معلومات عن وظيفتك:**
• تستطيع استلام راتبك كل 5 دقائق
• كل راتب يمنحك خبرة
• عند ملء الخبرة تترقى وتزيد راتبك
• يمكنك تغيير وظيفتك بـ `وظيفة جديدة`

━━━━━━━━━━━━━━━━━━━━
📈 **رصيدك الحالي:** {new_points:,} 💵
            """
            
            await send_group_msg(ws, room, salary_msg)
            return
        
        # التحقق من التبريد
        user_data = USER_JOBS[frm]
        last_salary = user_data["last_salary"]
        cooldown = JOBS_DATA["salary_cooldown"]
        
        if current_time - last_salary < cooldown:
            remaining = int(cooldown - (current_time - last_salary))
            minutes = remaining // 60
            seconds = remaining % 60
            
            await send_group_msg(ws, room,
                f"⏳ @{frm} يجب الانتظار قبل استلام الراتب التالي!\n"
                f"⏰ الوقت المتبقي: {minutes} دقيقة و {seconds} ثانية\n"
                f"💼 الوظيفة: {user_data['job']}\n"
                f"💰 الراتب القادم: {user_data['salary']:,} 💵"
            )
            return
        
        # حساب الراتب مع المكافآت
        salary_amount = user_data["salary"]
        
        # مكافأة المستوى
        level_bonus = user_data["level"] * 100
        salary_amount += level_bonus
        
        # تحديث النقاط
        new_points = update_user_points(frm, salary_amount, "salary")
        
        # تحديث بيانات المستخدم
        USER_JOBS[frm]["last_salary"] = current_time
        USER_JOBS[frm]["total_earned"] += salary_amount
        USER_JOBS[frm]["days_worked"] += 1
        
        # إضافة خبرة
        USER_JOBS[frm]["xp"] += GAME_POINTS["salary"]["xp_per_salary"]
        
        # التحقق من الترقية
        level_up_msg = ""
        if USER_JOBS[frm]["xp"] >= 100 and USER_JOBS[frm]["level"] < 10:
            USER_JOBS[frm]["level"] += 1
            USER_JOBS[frm]["xp"] = 0
            
            # زيادة الراتب مع الترقية
            promotion_bonus = GAME_POINTS["salary"]["promotion_bonus"] * USER_JOBS[frm]["level"]
            USER_JOBS[frm]["salary"] += promotion_bonus
            
            level_up_msg = f"""
🎉 **ترقية!** 🎉

📈 المستوى الجديد: {USER_JOBS[frm]["level"]}
💰 زيادة الراتب: +{promotion_bonus:,} 💵
💼 الراتب الشهري الجديد: {USER_JOBS[frm]["salary"]:,} 💵
            """
        
        # بناء رسالة الراتب
        salary_msg = f"""
💰 **رواتب الشركة** 💰

━━━━━━━━━━━━━━━━━━━━
👤 الموظف: @{frm}
🏢 الوظيفة: {user_data['job']}
📊 المستوى: {user_data['level']}
⭐ الخبرة: {USER_JOBS[frm]['xp']}/100

━━━━━━━━━━━━━━━━━━━━
💵 **تفاصيل الراتب:**
├─ الراتب الأساسي: {user_data['salary']:,} 💵
├─ مكافأة المستوى: +{level_bonus:,} 💵
└─ **الإجمالي:** **{salary_amount:,} 💵**

━━━━━━━━━━━━━━━━━━━━
📈 **إحصائياتك:**
├─ الأيام التي عملتها: {USER_JOBS[frm]['days_worked']} يوم
├─ إجمالي الأرباح: {USER_JOBS[frm]['total_earned']:,} 💵
└─ الرصيد الحالي: {new_points:,} 💵

━━━━━━━━━━━━━━━━━━━━
⏰ **الراتب القادم:** بعد 5 دقائق
            """
        
        if level_up_msg:
            salary_msg += f"\n{level_up_msg}"
        
        await send_group_msg(ws, room, salary_msg)
    
    # أمر تغيير الوظيفة
    elif msg == "وظيفة جديدة":
        if frm not in USER_JOBS:
            await send_group_msg(ws, room, f"⚠️ @{frm} ليس لديك وظيفة بعد! اكتب `راتب` لتبدأ")
            return
        
        # الحصول على وظيفة جديدة
        new_job = get_random_job()
        old_job = USER_JOBS[frm]["job"]
        old_salary = USER_JOBS[frm]["salary"]
        
        # تحديث الوظيفة
        USER_JOBS[frm]["job"] = new_job["name"]
        USER_JOBS[frm]["salary"] = new_job["salary"]
        
        # إرسال رسالة تغيير الوظيفة
        job_change_msg = f"""
🔄 **تغيير الوظيفة** 🔄

━━━━━━━━━━━━━━━━━━━━
👤 الموظف: @{frm}

📊 **الوظيفة السابقة:**
├─ {old_job}
└─ الراتب: {old_salary:,} 💵

📈 **الوظيفة الجديدة:**
├─ {new_job["name"]}
└─ الراتب: {new_job["salary"]:,} 💵

━━━━━━━━━━━━━━━━━━━━
📈 **المعلومات الحالية:**
├─ المستوى: {USER_JOBS[frm]["level"]}
├─ الخبرة: {USER_JOBS[frm]["xp"]}/100
├─ الأيام: {USER_JOBS[frm]["days_worked"]} يوم
└─ إجمالي الأرباح: {USER_JOBS[frm]["total_earned"]:,} 💵

━━━━━━━━━━━━━━━━━━━━
💡 **يمكنك استلام راتبك الجديد بـ `راتب`**
            """
        
        await send_group_msg(ws, room, job_change_msg)
    
    # أمر معلومات الوظيفة
    elif msg == "وظيفتي":
        if frm not in USER_JOBS:
            await send_group_msg(ws, room, f"⚠️ @{frm} ليس لديك وظيفة بعد! اكتب `راتب` لتبدأ")
            return
        
        user_data = USER_JOBS[frm]
        current_time = time.time()
        
        # حساب الوقت المتبقي للراتب التالي
        time_since_last = current_time - user_data["last_salary"]
        time_remaining = max(0, JOBS_DATA["salary_cooldown"] - time_since_last)
        
        if time_remaining > 0:
            minutes = time_remaining // 60
            seconds = time_remaining % 60
            next_salary = f"{int(minutes)}:{int(seconds):02d}"
        else:
            next_salary = "جاهز الآن! ✨"
        
        # بناء رسالة معلومات الوظيفة
        job_info_msg = f"""
📋 **معلومات الوظيفة** 📋

━━━━━━━━━━━━━━━━━━━━
👤 الموظف: @{frm}
🏢 الوظيفة: {user_data['job']}
📊 المستوى: {user_data['level']}
⭐ الخبرة: {user_data['xp']}/100

━━━━━━━━━━━━━━━━━━━━
💰 **الراتب:**
├─ الراتب الشهري: {user_data['salary']:,} 💵
├─ مكافأة المستوى: +{user_data['level'] * 100:,} 💵
└─ الراتب الإجمالي: {user_data['salary'] + (user_data['level'] * 100):,} 💵

━━━━━━━━━━━━━━━━━━━━
📈 **الإحصائيات:**
├─ الأيام: {user_data['days_worked']} يوم
├─ إجمالي الأرباح: {user_data['total_earned']:,} 💵
└─ الراتب التالي: {next_salary}

━━━━━━━━━━━━━━━━━━━━
🎯 **الهدف القادم:**
└─ الترقية عند: {100 - user_data['xp']} خبرة
            """
        
        await send_group_msg(ws, room, job_info_msg)
    
    # أمر قائمة
    elif msg == "قائمة":
        jobs_list = []
        for i, job in enumerate(JOBS_DATA["jobs"][:15], 1):  # عرض أول 15 وظيفة
            jobs_list.append(f"{i}. {job['name']} - {job['salary']:,} 💵")
        
        jobs_msg = f"""
🏢 **قائمة المتاحة** ({len(JOBS_DATA['jobs'])} وظيفة)

━━━━━━━━━━━━━━━━━━━━
{chr(10).join(jobs_list)}

━━━━━━━━━━━━━━━━━━━━
💡 **للحصول على وظيفة:**
اكتب `راتب` للحصول على وظيفة عشوائية
اكتب `وظيفة جديدة` لتغيير وظيفتك

📊 **نطاق الرواتب:**
├─ الحد الأدنى: {JOBS_DATA['min_salary']:,} 💵
└─ الحد الأقصى: {JOBS_DATA['max_salary']:,} 💵
            """
        
        await send_group_msg(ws, room, jobs_msg)

# أضف هذه الاستيرادات في الأعلى إذا لم تكن موجودة
import json
import os

# دالة حفظ بيانات الوظائف
def save_jobs_data():
    """حفظ بيانات الوظائف"""
    try:
        with open("jobs_data.json", "w", encoding="utf-8") as f:
            json.dump(USER_JOBS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات الوظائف")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات الوظائف: {e}")

def load_jobs_data():
    """تحميل بيانات الوظائف"""
    global USER_JOBS
    try:
        if os.path.exists("jobs_data.json"):
            with open("jobs_data.json", "r", encoding="utf-8") as f:
                USER_JOBS = json.load(f)
            print(f"✅ تم تحميل بيانات {len(USER_JOBS)} مستخدم في نظام الوظائف")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات الوظائف: {e}")
        USER_JOBS = {}

# أضف في دالة التشغيل الرئيسية
load_jobs_data()

# أضف هذه الدوال للحفظ التلقائي
async def auto_save_jobs_data():
    """الحفظ التلقائي لبيانات الوظائف"""
    while True:
        await asyncio.sleep(300)  # كل 5 دقائق
        try:
            save_jobs_data()
        except Exception as e:
            print(f"❌ خطأ في الحفظ التلقائي للوظائف: {e}")


async def spawn_dragon_in_room(ws, room, bot_username):
    """ظهور التنين في غرفة محددة"""
    try:
        # **أضف هذا التحقق في البداية**
        if not is_game_enabled(bot_username, room, "dragon"):
    #        print(f"🐉 [{bot_username}] ظهور التنين معطل في غرفة {room} - لن يظهر")
            return
        
        dragon_name = random.choice(DRAGON_DATA["dragon_names"])
        dragon_id = f"dragon_{int(time.time())}"
        
        ACTIVE_DRAGONS[room] = {
            "id": dragon_id,
            "name": dragon_name,
            "spawn_time": time.time(),
            "bot_username": bot_username,
            "hunter": None,
            "caught": False
        }
        
        # رسالة ظهور التنين
        spawn_message = f"""🐉 dragon is comeing send  !!
        """
        url = "https://up6.cc/2026/01/176913910947281.png"
        await send_group_image(ws, room, url)
        await send_group_msg(ws, room, spawn_message)
        print(f"🐉 [{bot_username}] ظهر التنين {dragon_name} في غرفة {room}")
        
    except Exception as e:
        print(f"❌ خطأ في ظهور التنين: {str(e)}")

async def start_dragon_spawn_system():
    """نظام ظهور التنين التلقائي"""
    print("🐉 نظام التنين تم تفعيله!")
    
    while True:
        try:
            await asyncio.sleep(DRAGON_DATA["appearance_interval"])
            
            # ظهور التنين في جميع الغرف النشطة للبوتات الناطقة
            for bot_username, bot_data in SUB_BOTS.items():
                if not bot_data.get('silent', False):  # البوتات الناطقة فقط
                    for room in bot_data['rooms']:
                        ws = get_ws_for_bot(bot_username)
                        if ws and room not in ACTIVE_DRAGONS:
                            await spawn_dragon_in_room(ws, room, bot_username)
                            await asyncio.sleep(1)  # تأخير بين الغرف
            
            # تنظيف التنانين القديمة بعد 16 دقيقة
            current_time = time.time()
            for room, dragon in list(ACTIVE_DRAGONS.items()):
                if current_time - dragon["spawn_time"] > DRAGON_DATA["appearance_interval"] + 60:
                    if not dragon["caught"]:
                        ws = get_ws_for_bot(dragon["bot_username"])
                        if ws:
                            await send_group_msg(ws, room, 
                                f"🌅 التنين {dragon['name']} غادر مع شروق الشمس!\n"
                                f"⏰ لم يصطاده أحد هذه المرة 💔"
                            )
                    del ACTIVE_DRAGONS[room]
                    
        except Exception as e:
            print(f"❌ خطأ في نظام التنين: {str(e)}")
            await asyncio.sleep(60)


async def handle_dragon_hunt(ws, data, bot_username, is_silent):
    """معالجة محاولة اصطياد التنين"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # **أضف هذا التحقق في البداية**
    if not is_game_enabled(bot_username, room, "dragon"):
    #    print(f"🐉 [{bot_username}] التنين معطل في غرفة {room} - تجاهل أمر shot")
        return
    
    if msg == "shot":
        # التحقق من وجود تنين في الغرفة
        if room not in ACTIVE_DRAGONS:
            await send_group_msg(ws, room, 
                f"⚠️ @{frm} لا يوجد تنين في الغرفة الآن!\n"
                f"⏰ يظهر التنين كل 15 دقيقة"
            )
            return
        
        dragon = ACTIVE_DRAGONS[room]
        
        # التحقق من التبريد
        current_time = time.time()
        if frm in DRAGON_COOLDOWNS:
            time_since_last_hunt = current_time - DRAGON_COOLDOWNS[frm]
            if time_since_last_hunt < DRAGON_DATA["hunt_cooldown"]:
                remaining = int(DRAGON_DATA["hunt_cooldown"] - time_since_last_hunt)
                minutes = remaining // 60
                seconds = remaining % 60
                await send_group_msg(ws, room,
                    f"⏳ @{frm} يجب الانتظار قبل محاولة أخرى!\n"
                    f"⏰ المتبقي: {minutes} دقيقة و {seconds} ثانية"
                )
                return
        
        # تحديث وقت المحاولة
        DRAGON_COOLDOWNS[frm] = current_time
        
        # رسالة بداية المحاولة
        url = "https://up6.cc/2026/01/176913863007611.png"
        await send_group_image(ws, room, url)
   #     await send_group_msg(ws, room,
     #       f"🎯 @{frm} يحاول اصطياد التنين {dragon['name']}...\n"
     #       f"🎰 جارٍ تدوير الحظ..."
    #    )
        
        await asyncio.sleep(2)
        
        # حساب فرصة الاصطياد (5% فقط)
        catch_chance = DRAGON_DATA["base_catch_chance"]
        is_caught = random.randint(1, 100) <= catch_chance
        
        if is_caught:
            # فوز واصطياد التنين
            dragon["caught"] = True
            dragon["hunter"] = frm
            
            # اختيار جملة عشوائية للفوز
            catch_phrase = random.choice(DRAGON_DATA["catch_phrases"])
            
            # إعطاء المكافأة الأساسية
            reward = DRAGON_DATA["reward_points"]
            new_points = update_user_points(frm, reward, "dragon_hunt")
            
            # فرصة 30% للحصول على حيوان إضافي
            animal_reward = ""
            if random.randint(1, 100) <= 30:
                animal_key = random.choice(list(DRAGON_DATA["animal_rewards"].keys()))
                animal = DRAGON_DATA["animal_rewards"][animal_key]
                animal_points = animal["points"]
                update_user_points(frm, animal_points, "dragon_animal")
                animal_reward = f"\n➕ حصلت أيضاً على {animal['name']} (+{animal_points:,} نقطة)"
            
            # بناء رسالة الفوز
            win_message = f"""
🎉━━━━━━━━━━━━━━━━━━━━🎉
   *مبروك! لقد اصطدت التنين!* 🏆
   
   🎯 الصياد: @{frm}
   🐉 التنين: {dragon['name']}
   {catch_phrase}
   
   💰 **المكافآت:**
   ├─ +{reward:,} نقطة 🎯
   {f'   ├─ {animal_reward}' if animal_reward else ''}
   └─ الرصيد الجديد: {new_points:,} نقطة
   
   👑 أنت الآن صياد التنين الأسطوري!
🎉━━━━━━━━━━━━━━━━━━━━🎉
            """
            url2 = "https://up6.cc/2026/01/176913888438281.png"
            await send_group_image(ws, room, url2)
            await send_group_msg(ws, room, win_message)
            
            # إعلام جميع الغرف بالفائز
            await broadcast_dragon_hunt(frm, dragon["name"], room, reward)
            
            # حذف التنين من القائمة النشطة
            del ACTIVE_DRAGONS[room]
            
        else:
            # فشل المحاولة
            escape_phrase = random.choice(DRAGON_DATA["escape_phrases"])
            
            # اختيار حيوان عشوائي (بنسبة 40%)
            animal_message = ""
            if random.randint(1, 100) <= 40:
                animals = list(DRAGON_DATA["animal_rewards"].keys())
                # إزالة الحيوانات النادرة
                common_animals = [a for a in animals if a not in ["lion", "giraffe"]]
                animal_key = random.choice(common_animals)
                animal = DRAGON_DATA["animal_rewards"][animal_key]
                animal_points = animal["points"]
                update_user_points(frm, animal_points, "dragon_animal")
                current_points = get_user_points(frm)
                animal_message = f"\n🎁 لحسن حظك، اصطدت {animal['name']}! (+{animal_points:,} نقطة)"
            
            fail_message = f"""
😢━━━━━━━━━━━━━━━━━━━━😢
   🐉 التنين: {dragon['name']}
   {escape_phrase}
   {animal_message if animal_message else '🍀 حظاً أوفر في المرة القادمة!'}
😢━━━━━━━━━━━━━━━━━━━━😢
            """
            
            await send_group_msg(ws, room, fail_message)


async def broadcast_dragon_hunt(hunter, dragon_name, room, reward):
    """بث خبر اصطياد التنين لجميع الغرف"""
    try:
        broadcast_message = f"""
🏆━━━━━━━━━━━━━━━━━━━━🏆
   *إنجاز تاريخي!* 📢
   
   👑 الصياد: @{hunter}
   🐉 التنين: {dragon_name}
   🏠 من غرفة: {room}
   💰 الجائزة: {reward:,} نقطة
   
   ⭐ صياد التنين الأسطوري!
   🎉 تهانينا للفائز!
🏆━━━━━━━━━━━━━━━━━━━━🏆
        """
        
        # إرسال لجميع الغرف عبر البوتات الناطقة
        for bot_name, bot_data in SUB_BOTS.items():
            if not bot_data.get('silent', False):  # البوتات الناطقة فقط
                for bot_room in bot_data['rooms']:
                    if bot_room != room:  # لا نرسل للغرفة الأصلية
                        try:
                            bot_ws = get_ws_for_bot(bot_name)
                            if bot_ws:
                                await send_group_msg(bot_ws, bot_room, broadcast_message)
                        except Exception as e:
                            print(f"❌ خطأ في بث التنين للغرفة {bot_room}: {str(e)}")
        
        print(f"📢 تم بث خبر اصطياد التنين بواسطة @{hunter}")
        
    except Exception as e:
        print(f"❌ خطأ في بث التنين: {str(e)}")


async def handle_dragon_info(ws, data, bot_username, is_silent):
    """عرض معلومات عن التنين"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # **أضف هذا التحقق**
    if not is_game_enabled(bot_username, room, "dragon"):
        print(f"🐉 [{bot_username}] التنين معطل في غرفة {room} - تجاهل أمر dragon")
        return
    
    if msg == "dragon" or msg == "تنين":
        info_message = f"""
🐲━━━━━━━━━━━━━━━━━━━━🐲
   *لعبة التنين الأسطوري* 🎮
   ⚠️ **تحذير:**
   يمكن أن يهرب التنين ويضحك عليك!
   
   🏆 **أفضل الصيادين:**
   {await get_top_dragon_hunters()}
🐲━━━━━━━━━━━━━━━━━━━━🐲
        """
        
        await send_group_msg(ws, room, info_message)
        
        # إذا كان هناك تنين نشط
        if room in ACTIVE_DRAGONS:
            dragon = ACTIVE_DRAGONS[room]
            time_elapsed = int(time.time() - dragon["spawn_time"])
            time_remaining = max(0, DRAGON_DATA["appearance_interval"] - time_elapsed)
            minutes = time_remaining // 60
            seconds = time_remaining % 60
            
            await send_group_msg(ws, room,
                f"🐉 **التنين النشط الآن:**\n"
                f"🏷️ الاسم: {dragon['name']}\n"
                f"⏰ سيختفي بعد: {minutes}:{seconds:02d}"
            )

async def get_top_dragon_hunters(limit=5):
    """الحصول على أفضل صيادي التنانين"""
    try:
        points_data = load_points_data()
        dragon_hunters = []
        
        for username, data in points_data.items():
            if "dragon_hunt" in data.get("games", {}):
                game_data = data["games"]["dragon_hunt"]
                if game_data.get("total_points", 0) > 0:
                    dragon_hunters.append({
                        "username": username,
                        "points": game_data["total_points"],
                        "wins": game_data.get("wins", 0)
                    })
        
        # ترتيب حسب النقاط
        dragon_hunters.sort(key=lambda x: x["points"], reverse=True)
        
        if not dragon_hunters:
            return "لا توجد إحصائيات بعد"
        
        top_list = []
        for i, hunter in enumerate(dragon_hunters[:limit], 1):
            medal = ""
            if i == 1:
                medal = "🥇"
            elif i == 2:
                medal = "🥈"
            elif i == 3:
                medal = "🥉"
            else:
                medal = f"{i}."
            
            top_list.append(f"{medal} @{hunter['username']}: {hunter['wins']} 🐉 | {hunter['points']:,} نقطة")
        
        return "\n".join(top_list)
        
    except Exception as e:
        print(f"❌ خطأ في جلب أفضل الصيادين: {str(e)}")
        return "جاري تحديث الإحصائيات..."


async def dragon_special_effects(ws, room, effect_type):
    """إضافة مؤثرات خاصة للتنين"""
    effects = {
        "appear": [
            "🌩️ تظهر بروق في السماء...",
            "🔥 تسمع هدير النار...",
            "🌪️ تبدأ عاصفة شديدة...",
            "💥 يرتجف الأرض تحت قدميك...",
            "👁️ تشعر بأن عيناً تراقبك..."
        ],
        "escape": [
            "🌈 يترك قوس قزح خلفه",
            "💫 يختفي في وميض من النور",
            "🌌 يطير نحو النجوم",
            "🌅 يغوص في الأفق",
            "🌀 يدور ويختفي في دوامة"
        ],
        "catch": [
            "✨ يتلألأ بضوء ساحر",
            "🌟 ينفجر نجوماً صغيرة",
            "🎇 يطلق ألعاب نارية",
            "💎 يتحول إلى أحجار كريمة",
            "🏆 يسلمك التاج باحترام"
        ]
    }
    
    if effect_type in effects:
        effect = random.choice(effects[effect_type])
        await send_group_msg(ws, room, f"✨ {effect}")
        await asyncio.sleep(1)

# تحديث دالة spawn_dragon_in_room
async def spawn_dragon_in_room(ws, room, bot_username):
    """ظهور التنين مع مؤثرات خاصة"""
    try:
        # **أضف هذا التحقق**
        if not is_game_enabled(bot_username, room, "dragon"):
            print(f"🐉 [{bot_username}] ظهور التنين معطل في غرفة {room}")
            return
        
        # مؤثرات قبل الظهور
        await dragon_special_effects(ws, room, "appear")
        await asyncio.sleep(2)
        
        dragon_name = random.choice(DRAGON_DATA["dragon_names"])
        dragon_id = f"dragon_{int(time.time())}"
        
        # اختيار وصف عشوائي للتنين
        dragon_descriptions = [
            f"تنين ضخم بجناحين عريضين وعيون تتقد ناراً 🔥",
            f"مخلوق أسطوري يلفه الغموض وقوة لا توصف ✨",
            f"حارس الكنوز القديم الذي يختبئ في الجبال 🏔️",
            f"سيد السماء الذي يراقب العالم من علٍ 🌌",
            f"كائن سحري ورث قوة الأجداد العظماء 👑"
        ]
        
        description = random.choice(dragon_descriptions)
        
        ACTIVE_DRAGONS[room] = {
            "id": dragon_id,
            "name": dragon_name,
            "description": description,
            "spawn_time": time.time(),
            "bot_username": bot_username,
            "hunter": None,
            "caught": False,
            "attempts": 0  # عدد المحاولات عليه
        }
        
        # رسالة ظهور التنين مع وصف
        spawn_message = f"""
🐉 dragon is comeing send ( shot ) !!
        """
        
        await send_group_msg(ws, room, spawn_message)
     #   print(f"🐉 [{bot_username}] ظهر التنين {dragon_name} في غرفة {room}")
        
        # مؤثرات بعد الظهور
        await asyncio.sleep(1)
     #   await send_group_msg(ws, room, "👁️ التنين ينظر حوله بفضول...")
        
    except Exception as e:
        print(f"❌ خطأ في ظهور التنين: {str(e)}")


async def handle_group_hunt(ws, data, bot_username, is_silent):
    """نظام الصيد الجماعي للتنين"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "group hunt" or msg == "صيد جماعي":
        if room not in ACTIVE_DRAGONS:
            await send_group_msg(ws, room, "⚠️ يجب أن يكون هناك تنين نشط للصيد الجماعي!")
            return
        
        dragon = ACTIVE_DRAGONS[room]
        
        # بدء الصيد الجماعي
        await send_group_msg(ws, room,
            f"🏹 **بدء الصيد الجماعي!** 🏹\n\n"
            f"🐉 الهدف: {dragon['name']}\n"
            f"👥 القائد: @{frm}\n"
            f"⏰ الوقت: 30 ثانية للانضمام\n\n"
            f"📢 للانضمام اكتب: `join hunt`"
        )
        
        # جمع المشاركين
        hunters = [frm]
        end_time = time.time() + 30
        
        while time.time() < end_time:
            try:
                # يمكنك إضافة منطق لجمع المشاركين
                await asyncio.sleep(1)
            except:
                break
        
        if len(hunters) >= 3:
            # زيادة فرصة النجاح بالصيد الجماعي
            await execute_group_hunt(ws, room, hunters, dragon)
        else:
            await send_group_msg(ws, room, "❌ لم يكتمل العدد المطلوب (3 صيادين)")


async def search_music_async(search_query):
    """بحث غير متزامن عن الموسيقى"""
    try:
        # استخدام thread pool لتجنع تجميد البرنامج
        loop = asyncio.get_event_loop()
        
        # تشغيل البحث في thread منفصل
        music_info = await loop.run_in_executor(
            None, 
            scrape_music_from_yt, 
            search_query
        )
        
        if music_info:
            print(f"✅ Found: {music_info.get('title')}")
            return music_info
        else:
            # محاولة بديلة مع تنظيف النص
            cleaned_query = clean_search_query(search_query)
            if cleaned_query != search_query:
                music_info = await loop.run_in_executor(
                    None,
                    scrape_music_from_yt,
                    cleaned_query
                )
                return music_info
                
        return None
        
    except Exception as e:
        print(f"❌ Async search error: {str(e)}")
        return None

def clean_search_query(query):
    """تنظيف نص البحث"""
    # إزالة الرموز الخاصة
    import re
    query = re.sub(r'[^\w\s\u0600-\u06FF\-\.\(\)]', ' ', query)
    query = ' '.join(query.split())  # إزالة المسافات الزائدة
    
    # استبدال الكلمات الشائعة
    replacements = {
        'اغنيه': '',
        'اغنية': '',
        'أغنية': '',
        'أغنيه': '',
        'اغاني': '',
        'أغاني': '',
        'song': '',
        'music': '',
        'mp3': '',
        'فيديو كليب': '',
        'كليب': '',
        'فيديو': ''
    }
    
    for word, replacement in replacements.items():
        query = query.replace(word, replacement)
    
    return query.strip()

def search_music_enhanced(search_query, max_results=1):
    """
    بحث محسن عن الموسيقى مع استخراج رابط صوت مباشر
    """
    import re
    
    ydl_opts = {
        'format': 'bestaudio/best',
        'quiet': True,
        'no_warnings': True,
        'default_search': 'ytsearch',
        'noplaylist': True,
        'extract_flat': False,  # تغيير إلى False لاستخراج معلومات مفصلة
        'socket_timeout': 15,
        'source_address': '0.0.0.0',
        'force-ipv4': True,
        'cachedir': False,
        'no_color': True,
        'skip_download': True,
        'ignoreerrors': True,
        'no_check_certificate': True,
        'prefer_insecure': True,
        'verbose': False,
    }
    
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # تنظيف الاستعلام
            cleaned_query = re.sub(r'[^\w\s\u0600-\u06FF\-\.\(\)]', ' ', search_query.strip())
            cleaned_query = ' '.join(cleaned_query.split())
            
            if not cleaned_query:
                print(f"❌ استعلام بحث فارغ: {search_query}")
                return []
            
            print(f"🔍 بحث عن: '{cleaned_query}'")
            
            # البحث باستخدام ytsearch
            search_url = f"ytsearch{max_results}:{cleaned_query}"
            info = ydl.extract_info(search_url, download=False)
            
            if not info or 'entries' not in info or not info['entries']:
                print(f"❌ لا توجد نتائج لـ: {cleaned_query}")
                return []
            
            music_list = []
            for entry in info['entries'][:max_results]:
                if not entry:
                    continue
                
                try:
                    # الحصول على أفضل تنسيق صوتي
                    formats = entry.get('formats', [])
                    
                    # ترتيب التنسيقات حسب جودة الصوت
                    audio_formats = [
                        f for f in formats 
                        if f.get('acodec') != 'none' 
                        and f.get('vcodec') == 'none'  # صوت فقط
                        and f.get('filesize', 0) > 10240
                    ]
                    
                    # أخذ أفضل تنسيق
                    if audio_formats:
                        best_format = max(audio_formats, key=lambda x: x.get('abr', 0) or 0)
                        audio_url = best_format.get('url', '')
                    else:
                        # إذا لم نجد تنسيق صوت منفصل، نأخذ أفضل تنسيق عام
                        best_format = max(formats, key=lambda x: x.get('abr', 0) or x.get('quality', 0) or 0)
                        audio_url = best_format.get('url', '')
                    
                    if not audio_url:
                        print(f"⚠️ لا يوجد رابط صوت للفيديو: {entry.get('title', 'بدون عنوان')}")
                        continue
                    
                    # معلومات الأغنية
                    duration = entry.get('duration', 0)
                    if isinstance(duration, (int, float)):
                        duration = float(duration)
                    
                    music_info = {
                        'url': audio_url,
                        'title': entry.get('title', 'بدون عنوان'),
                        'duration': duration,
                        'thumbnail': entry.get('thumbnail', ''),
                        'webpage_url': entry.get('webpage_url', ''),
                        'channel': entry.get('channel', entry.get('uploader', 'غير معروف')),
                        'view_count': entry.get('view_count', 0),
                        'id': entry.get('id', ''),
                    }
                    
                    music_list.append(music_info)
                    print(f"✅ وجد: {music_info['title'][:50]} - {duration}ثانية - {audio_url[:50]}...")
                    
                except Exception as e:
                    print(f"⚠️ خطأ في معالجة الفيديو: {str(e)}")
                    continue
            
            print(f"📊 تم العثور على {len(music_list)} نتيجة مناسبة")
            return music_list
            
    except Exception as e:
        print(f"🎵 خطأ في البحث: {str(e)}")
        print(f"تفاصيل الخطأ: {traceback.format_exc()}")
        return []

class MusicQueueManager:
    """مدير قوائم انتظار الموسيقى"""
    
    def __init__(self):
        self.queues = {}
        self.currently_playing = {}
        self.queue_history = {}
    
    def add_to_queue(self, room, music_info, requester):
        """إضافة أغنية إلى قائمة الانتظار"""
        if room not in self.queues:
            self.queues[room] = []
        
        queue_item = {
            'music': music_info,
            'requester': requester,
            'added_time': time.time(),
            'status': 'waiting'
        }
        
        self.queues[room].append(queue_item)
        
        # الحفاظ على الحجم
        if len(self.queues[room]) > MAX_AUDIO_QUEUE_SIZE:
            self.queues[room] = self.queues[room][-MAX_AUDIO_QUEUE_SIZE:]
        
        position = len(self.queues[room])
        return position
    
    def get_next_in_queue(self, room):
        """الحصول على الأغنية التالية"""
        if room in self.queues and self.queues[room]:
            return self.queues[room].pop(0)
        return None
    
    def clear_queue(self, room):
        """مسح قائمة الانتظار"""
        if room in self.queues:
            removed = len(self.queues[room])
            self.queues[room] = []
            return removed
        return 0
    
    def get_queue_status(self, room):
        """الحصول على حالة القائمة"""
        if room not in self.queues or not self.queues[room]:
            return None
        
        queue_info = {
            'current': self.currently_playing.get(room),
            'upcoming': self.queues[room][:5],
            'total': len(self.queues[room])
        }
        return queue_info

# إنشاء نسخة عامة
music_queue_manager = MusicQueueManager()



# إضافة متغيرات عامة في بداية الملف
MUSIC_CACHE = {}
CACHE_TIMEOUT = 60  # 60 ثانية فقط

async def handle_music_commands(ws, data, bot_username, is_silent):
    """
    معالجة أوامر الموسيقى المحسنة
    """
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    print(f"🎵 أمر موسيقي: '{msg}' من @{frm} في {room}")
    
    # **التحقق من الأرقام أولاً (هذا مهم!)**
    if msg in ["1", "2", "3", "4", "5"]:
        cache_key = f"{room}_{frm}"
        print(f"🔍 التحقق من الكاش للمفتاح: {cache_key}")
        
        if cache_key in MUSIC_CACHE:
            print(f"✅ وجد كاش للمستخدم")
            cache_data = MUSIC_CACHE[cache_key]
            options = cache_data.get('options', [])
            
            try:
                choice_idx = int(msg) - 1
                print(f"📝 اختيار رقم {msg} -> فهرس {choice_idx}")
                print(f"📊 عدد الخيارات: {len(options)}")
                
                if 0 <= choice_idx < len(options):
                    music_info = options[choice_idx]
                    print(f"🎵 تم اختيار: {music_info['title']}")
                    
                    # إزالة من الكاش
                    del MUSIC_CACHE[cache_key]
                    print(f"🗑️ تم مسح الكاش")
                    
                    # تأكيد الاختيار
                    await send_group_msg(ws, room,
                        f"✅ @{frm}\nتم اختيار الأغنية رقم {msg}\n"
                        f"⏳ جاري التشغيل..."
                    )
                    
                    # تشغيل الأغنية
                    await play_music_in_room(ws, room, frm, music_info)
                else:
                    await send_group_msg(ws, room,
                        f"❌ @{frm}\nرقم غير صحيح!\n"
                        f"الخيارات المتاحة: 1 إلى {len(options)}"
                    )
            except Exception as e:
                print(f"❌ خطأ في معالجة الاختيار: {str(e)}")
                await send_group_msg(ws, room,
                    f"❌ @{frm}\nحدث خطأ في الاختيار"
                )
        else:
            print(f"❌ لا يوجد كاش للمستخدم")
            await send_group_msg(ws, room,
                f"❌ @{frm}\nلا توجد قائمة اختيارات نشطة!\n"
                f"يرجى البحث أولاً باستخدام: play اسم_الأغنية"
            )
        return  # **مهم: الخروج من الدالة بعد معالجة الرقم**
    
    # التحقق من صلاحية الحساب
    if not is_user_verified(frm):
        await send_group_msg(ws, room, 
            f"⛔ @{frm} حسابك غير موثق ❌\n"
            f"اذهب إلى @{MASTER_ACCOUNT} لتفعيل حسابك"
        )
        return
    
    # 1. تشغيل أغنية
    if msg.lower().startswith("play ") or msg.lower().startswith("playmusic "):
        search_query = msg.split(" ", 1)[1] if " " in msg else ""
        
        if not search_query or len(search_query) < 2:
            await send_group_msg(ws, room, 
                f"🎵 @{frm}\n❌ اكتب اسم الأغنية بعد play\n"
                f"مثال: play أغنية الحب"
            )
            return
        
        await send_group_msg(ws, room, 
            f"🔍 @{frm}\nجاري البحث عن: {search_query[:50]}..."
        )
        
        # البحث عن الموسيقى
        music_list = search_music_enhanced(search_query, max_results=5)
        
        if not music_list:
            await send_group_msg(ws, room,
                f"🎵 @{frm}\n❌ لم أجد: {search_query}\n"
                f"⚠️ جرب اسم آخر أو كلمات مختلفة"
            )
            return
        
        # عرض الخيارات إذا كان هناك أكثر من نتيجة
        if len(music_list) > 1:
            options_msg = f"""
🎵 **اختر أغنية للعضو @{frm}:**

"""
            for i, music in enumerate(music_list[:5], 1):
                title = music['title']
                if len(title) > 45:
                    title = title[:42] + "..."
                
                duration = music['duration']
                minutes = duration // 60
                seconds = duration % 60
                
                options_msg += f"**{i}.** {title}\n"
                options_msg += f"   ⏱️ {minutes}:{seconds:02d} | 👤 {music.get('channel', 'Unknown')[:20]}\n\n"
            
            options_msg += f"**📝 ارسل رقم الأغنية (مثال: 1, 2, 3...)**\n"
            options_msg += f"⏰ المهلة: 60 ثانية"
            
            await send_group_msg(ws, room, options_msg)
            
            # تخزين الخيارات مؤقتاً
            cache_key = f"{room}_{frm}"
            MUSIC_CACHE[cache_key] = {
                'options': music_list,
                'time': time.time(),
                'query': search_query
            }
            
            print(f"💾 حفظ في الكاش: {cache_key} - {len(music_list)} خيارات")
            
            # تنظيف الكاش بعد المهلة
            asyncio.create_task(clear_music_cache(cache_key))
            return
        
        # إذا كانت هناك نتيجة واحدة فقط
        music_info = music_list[0]
        await play_music_in_room(ws, room, frm, music_info)
    
    # بقية الأوامر تبقى كما هي...
    elif msg.startswith(".so "):
        # ... نفس الكود السابق
        pass
    elif msg.startswith("queue "):
        # ... نفس الكود السابق
        pass
    # ... بقية الأوامر

async def clear_music_cache(cache_key):
    """تنظيف الكاش بعد فترة"""
    await asyncio.sleep(CACHE_TIMEOUT)
    if cache_key in MUSIC_CACHE:
        print(f"⏰ انتهت مهلة الكاش: {cache_key}")
        del MUSIC_CACHE[cache_key]
async def clear_music_cache(cache_key):
    """تنظيف الكاش بعد فترة"""
    await asyncio.sleep(120)  # دقيقتين
    if cache_key in MUSIC_CACHE:
        del MUSIC_CACHE[cache_key]


async def play_music_in_room(ws, room, requester, music_info):
    """
    تشغيل الموسيقى في غرفة معينة
    """
    try:
        print(f"🎵 بدء تشغيل الأغنية في {room}")
        print(f"   العنوان: {music_info.get('title', 'Unknown')}")
        print(f"   الرابط: {music_info.get('url', 'No URL')[:100]}")
        
        # التحقق من بيانات الموسيقى
        if not music_info or not music_info.get('url'):
            await send_group_msg(ws, room,
                f"❌ @{requester}\nبيانات الأغنية غير كاملة"
            )
            return
        
        # عرض معلومات الأغنية
        title = music_info.get('title', 'أغنية')
        duration = music_info.get('duration', 0)
        minutes = duration // 60
        seconds = duration % 60
        
        info_msg = f"""
🎼━━━━━━━━━━━━━━━━━━━━
   🎵 **تم العثور على:**
   
   📌 **العنوان:** {title[:60]}
   ⏱️ **المدة:** {minutes}:{seconds:02d}
   🎤 **طلب:** @{requester}
   🏠 **الغرفة:** {room}
   
   ⏳ جاري التشغيل...
🎼━━━━━━━━━━━━━━━━━━━━
        """
        await send_group_msg(ws, room, info_msg)
        
        # **إضافة: تأخير قصير لضمان استقبال الرسالة**
        await asyncio.sleep(0.5)
        
        # إرسال الصوت
        print(f"📤 جاري إرسال الصوت...")
        success = await send_group_msg_audio(ws, room, requester, music_info)
        
        if success:
            # رسالة نجاح
            await asyncio.sleep(1)
            success_msg = f"""
✅━━━━━━━━━━━━━━━━━━━━
   🎉 **تم التشغيل بنجاح!**
   
   🎵 {title[:50]}
   👤 @{requester}
   👍 استمتع بالأغنية!
✅━━━━━━━━━━━━━━━━━━━━
            """
            await send_group_msg(ws, room, success_msg)
            print(f"✅ تم تشغيل الأغنية بنجاح")
        else:
            await send_group_msg(ws, room,
                f"❌ @{requester}\nفشل تشغيل الأغنية"
            )
            print(f"❌ فشل تشغيل الأغنية")
            
    except Exception as e:
        print(f"❌ خطأ في play_music_in_room: {str(e)}")
        import traceback
        traceback.print_exc()
        await send_group_msg(ws, room,
            f"❌ @{requester}\nحدث خطأ أثناء التشغيل"
        )


async def broadcast_music_to_all_rooms(ws, room, requester, music_info):
    """
    بث الموسيقى لكل الغرف
    """
    try:
        # البداية في الغرفة الأصلية
        start_msg = f"""
🌐━━━━━━━━━━━━━━━━━━━━
   📢 **بث لكل الغرف**
   
   🎵 {music_info['title'][:50]}
   👤 @{requester}
   🏠 من غرفة: {room}
   
   ⏳ جاري البث...
🌐━━━━━━━━━━━━━━━━━━━━
        """
        await send_group_msg(ws, room, start_msg)
        
        # تشغيل في الغرفة الأصلية
        await send_group_msg_audio(ws, room, requester, music_info)
        
        # عدّ الغرف
        room_count = 0
        
        # البث لباقي الغرف
        for sub_bot, bot_data in SUB_BOTS.items():
            if not bot_data.get('silent', False):  # البث عبر البوتات الناطقة فقط
                for bot_room in bot_data['rooms']:
                    if bot_room != room:  # تجنب إعادة البث لنفس الغرفة
                        try:
                            sub_ws = get_ws_for_bot(sub_bot)
                            if sub_ws:
                                # رسالة لكل غرفة
                                room_msg = f"""
🎵━━━━━━━━━━━━━━━━━━━━
   📢 **بث موسيقي**
   
   🎵 {music_info['title'][:50]}
   👤 @{requester}
   🏠 من غرفة: {room}
   
   ⏳ جاري التشغيل...
🎵━━━━━━━━━━━━━━━━━━━━
                                """
                                await send_group_msg(sub_ws, bot_room, room_msg)
                                
                                # إرسال الصوت
                                await send_group_msg_audio(sub_ws, bot_room, requester, music_info)
                                
                                room_count += 1
                        except Exception as e:
                            print(f"❌ Error broadcasting to {bot_room}: {e}")
        
        # رسالة النهاية
        end_msg = f"""
✅━━━━━━━━━━━━━━━━━━━━
   🎉 **تم البث بنجاح!**
   
   📊 الإحصاءات:
   ├─ 🏠 الغرف: {room_count} غرفة
   ├─ ⏱️ المدة: {music_info['duration']} ثانية
   └─ 👤 المرسل: @{requester}
   
   🌐 تم البث لكل الغرف الناطقة
✅━━━━━━━━━━━━━━━━━━━━
        """
        await send_group_msg(ws, room, end_msg)
        
    except Exception as e:
        print(f"❌ Broadcast error: {str(e)}")
        await send_group_msg(ws, room,
            f"❌┃{requester}┃\nفشل البث لكل الغرف"
        )

async def extract_real_audio_url(youtube_url):
    """
    استخراج رابط صوت حقيقي من رابط يوتيوب
    """
    try:
        ydl_opts = {
            'format': 'bestaudio/best',
            'quiet': True,
            'no_warnings': True,
            'skip_download': True,
            'force-ipv4': True,
            'socket_timeout': 10,
        }
        
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            info = ydl.extract_info(youtube_url, download=False)
            
            formats = info.get('formats', [])
            best_audio = None
            max_bitrate = 0
            
            for fmt in formats:
                # التأكد من أن التنسيق صوتي فقط
                if fmt.get('acodec') != 'none' and fmt.get('vcodec') == 'none':
                    bitrate = fmt.get('abr', 0) or 0
                    if bitrate > max_bitrate:
                        max_bitrate = bitrate
                        best_audio = fmt
            
            if best_audio:
                return {
                    'url': best_audio['url'],
                    'bitrate': f"{max_bitrate}k",
                    'ext': best_audio.get('ext', 'mp3'),
                    'duration': info.get('duration', 0)
                }
            else:
                # إذا لم نجد صوتاً فقط، نأخذ أول تنسيق
                if formats:
                    return {
                        'url': formats[0]['url'],
                        'bitrate': '128k',
                        'ext': formats[0].get('ext', 'mp3'),
                        'duration': info.get('duration', 0)
                    }
    
    except Exception as e:
        print(f"❌ خطأ في استخراج الصوت: {str(e)}")
    
    return None


async def handle_user_list_advanced(ws, data, bot_username):
    msg = data.get('body', '').strip().lower()
    frm = data.get('from', '')
    room = data.get('room', '')

    # 1. أمر عرض العدد (.count)
    if msg == ".count" or msg == "العدد":
        users = ROOM_LIVE_USERS.get(room, set())
        count = len(users)
        await send_group_msg(ws, room, f"👥 عدد المتواجدين الآن: {count}")
        return

    # 2. أمر عرض المشرفين (.staff)
    if msg == ".staff" or msg == "المشرفين":
        bot_info = SUB_BOTS.get(bot_username, {})
        room_info = bot_info.get('rooms', {}).get(room, {})
        
        master = room_info.get('master', 'غير محدد')
        admins = room_info.get('additional_masters', [])
        
        staff_list = f"👑 المالك: @{master}\n"
        if admins:
            staff_list += "🛡️ المشرفين:\n" + "\n".join([f"• @{admin}" for admin in admins])
        else:
            staff_list += "🛡️ لا يوجد مشرفين إضافيين"
            
        await send_group_msg(ws, room, staff_list)
        return

    # 3. أمر عرض القائمة (.l)
    if msg == ".l" or msg == "لستة":
        # جلب المستخدمين من الذاكرة
        users = list(ROOM_LIVE_USERS.get(room, set()))
        
        # إذا كانت القائمة فارغة (البوت دخل حديثاً)، حاول جلبهم من الخادم أو انتظر التحديث
        if not users:
            # إضافة المتحدث الحالي على الأقل
            users = [frm]
            ROOM_LIVE_USERS[room] = set(users)

        # إزالة اسم البوت من القائمة
        if bot_username in users:
            users.remove(bot_username)
            
        users.sort() # ترتيب أبجدي
        total_users = len(users)
        
        if total_users == 0:
            await send_group_msg(ws, room, "👻 الغرفة فارغة حالياً")
            return

        # تقسيم المستخدمين إلى مجموعات (15 مستخدم في كل رسالة)
        chunk_size = 15
        chunks = [users[i:i + chunk_size] for i in range(0, len(users), chunk_size)]
        
        # حفظ البيانات للأمر .nx
        USER_PAGINATION[room] = {
            'chunks': chunks,
            'current_page': 0,
            'requester': frm,
            'timestamp': time.time()
        }

        # عرض الصفحة الأولى
        first_chunk = chunks[0]
        users_txt = "\n".join([f"👤 {u}" for u in first_chunk])
        
        response = f"""
📜 **قائمة المتواجدين ({total_users})**
━━━━━━━━━━━━
{users_txt}
━━━━━━━━━━━━
📄 صفحة 1 من {len(chunks)}
{"➡️ اكتب .nx للتالي" if len(chunks) > 1 else "✅ انتهت القائمة"}
"""
        await send_group_msg(ws, room, response)
        return

    # 4. أمر الصفحة التالية (.nx)
    if msg == ".nx":
        if room not in USER_PAGINATION:
            await send_group_msg(ws, room, "⚠️ لا توجد قائمة نشطة، اكتب .l أولاً")
            return

        pag_data = USER_PAGINATION[room]
        
        # التحقق من انتهاء وقت القائمة (5 دقائق)
        if time.time() - pag_data['timestamp'] > 300:
            del USER_PAGINATION[room]
            await send_group_msg(ws, room, "⏰ انتهى وقت القائمة، اكتب .l من جديد")
            return

        chunks = pag_data['chunks']
        next_page = pag_data['current_page'] + 1

        if next_page >= len(chunks):
            await send_group_msg(ws, room, "✅ تم عرض كافة الأسماء")
            del USER_PAGINATION[room]
            return

        # تحديث الصفحة الحالية
        pag_data['current_page'] = next_page
        
        current_chunk = chunks[next_page]
        users_txt = "\n".join([f"👤 {u}" for u in current_chunk])
        
        response = f"""
📜 **تتمة القائمة**
━━━━━━━━━━━━
{users_txt}
━━━━━━━━━━━━
📄 صفحة {next_page + 1} من {len(chunks)}
{"➡️ اكتب .nx للتالي" if next_page < len(chunks) - 1 else "✅ انتهت القائمة"}
"""
        await send_group_msg(ws, room, response)


USER_LISTS_CACHE = {}

class UserListManager:
    """مدير قوائم المستخدمين"""
    
    def __init__(self):
        self.cache = {}  # {room_bot: {"users": [], "chunks": [], "index": 0}}
    
    async def process_l_command(self, ws, frm, room, bot_username):
        """معالجة أمر .l لعرض المستخدمين"""
        try:
            print(f"📊 [{bot_username}] طلب قائمة المستخدمين من {frm}")
            
            # الحصول على المستخدمين
            users = await self.get_room_users(ws, room, bot_username)
            
            # إزالة البوت نفسه
            users = [u for u in users if u != bot_username]
            
            if not users:
                await send_group_msg(ws, room, "👻 الغرفة فارغة حالياً")
                return
            
            total = len(users)
            
            # إذا كان العدد 10 أو أقل
            if total <= 10:
                await self.send_simple_list(ws, room, users, total)
                return
            
            # تقسيم إلى مجموعات من 10
            chunks = [users[i:i+10] for i in range(0, total, 10)]
            
            # حفظ في الذاكرة المؤقتة
            key = self.generate_key(room, bot_username)
            self.cache[key] = {
                "users": users,
                "chunks": chunks,
                "index": 0,
                "total": total,
                "requester": frm,
                "time": time.time()
            }
            
            # عرض المجموعة الأولى
            await self.send_chunk(ws, room, chunks[0], 1, len(chunks), total)
            
            # تنظيف تلقائي بعد 5 دقائق
            asyncio.create_task(self.cleanup_cache(key))
            
        except Exception as e:
            print(f"❌ خطأ في .l: {str(e)}")
            await send_group_msg(ws, room, "⚠️ حدث خطأ في عرض القائمة")
    
    async def process_nx_command(self, ws, frm, room, bot_username):
        """معالجة أمر .nx للمجموعة التالية"""
        try:
            key = self.generate_key(room, bot_username)
            
            if key not in self.cache:
                await send_group_msg(ws, room, "⚠️ استخدم .l أولاً")
                return
            
            data = self.cache[key]
            
            # التحقق من المستخدم
            if data["requester"] != frm:
                return
            
            # التحقق من انتهاء الوقت (5 دقائق)
            if time.time() - data["time"] > 300:
                await send_group_msg(ws, room, "⏰ انتهى الوقت، استخدم .l مرة أخرى")
                del self.cache[key]
                return
            
            # المجموعة التالية
            next_index = data["index"] + 1
            chunks = data["chunks"]
            
            if next_index >= len(chunks):
                await send_group_msg(ws, room, "✅ تم عرض جميع المستخدمين")
                del self.cache[key]
                return
            
            # تحديث المؤشر
            data["index"] = next_index
            data["time"] = time.time()
            
            # عرض المجموعة
            await self.send_chunk(ws, room, chunks[next_index], next_index + 1, len(chunks), data["total"])
            
            # إذا كانت آخر مجموعة
            if next_index == len(chunks) - 1:
                del self.cache[key]
                
        except Exception as e:
            print(f"❌ خطأ في .nx: {str(e)}")
    
    async def get_room_users(self, ws, room, bot_username):
        """الحصول على مستخدمي الغرفة"""
        try:
            # محاولة 1: من الذاكرة المؤقتة
            if room in ROOM_USERS_CACHE:
                return list(ROOM_USERS_CACHE[room].keys())
            
            # محاولة 2: من بيانات البوت
            if bot_username in SUB_BOTS:
                bot_data = SUB_BOTS[bot_username]
                if 'room_users' in bot_data and room in bot_data['room_users']:
                    return bot_data['room_users'][room]
            
            # افتراضي: قائمة فارغة
            return []
            
        except Exception as e:
            print(f"❌ خطأ في جلب المستخدمين: {str(e)}")
            return []
    
    async def send_simple_list(self, ws, room, users, total):
        """إرسال قائمة بسيطة (10 أو أقل)"""
        users_text = "\n".join([f"{i+1}. @{user}" for i, user in enumerate(users)])
        
        msg = f"""
┏━━━━━━━━━━━━━━━━━━━┓
┃  👥 المستخدمون ({total})  
┣━━━━━━━━━━━━━━━━━━━┫
{users_text}
┗━━━━━━━━━━━━━━━━━━━┛
        """
        await send_group_msg(ws, room, msg)
    
    async def send_chunk(self, ws, room, chunk, current, total_chunks, total_users):
        """إرسال مجموعة من المستخدمين"""
        users_text = "\n".join([f"{i+1}. @{user}" for i, user in enumerate(chunk)])
        
        msg = f"""
┏━━━━━━━━━━━━━━━━━━━┓
┃  👥 المستخدمون ({total_users})
┃  📄 المجموعة {current}/{total_chunks}
┣━━━━━━━━━━━━━━━━━━━┫
{users_text}
┗━━━━━━━━━━━━━━━━━━━┛
"""
        
        if current < total_chunks:
            msg += "\n➡️ اكتب **.nx** للمجموعة التالية"
        else:
            msg += "\n✅ هذه آخر مجموعة"
        
        await send_group_msg(ws, room, msg)
    
    def generate_key(self, room, bot_username):
        """إنشاء مفتاح فريد"""
        return f"{room}_{bot_username}"
    
    async def cleanup_cache(self, key):
        """تنظيف الذاكرة المؤقتة"""
        await asyncio.sleep(300)  # 5 دقائق
        if key in self.cache:
            del self.cache[key]

# إنشاء نسخة عامة
user_list_manager = UserListManager()


async def track_user_join(room, username):
    """تسجيل دخول مستخدم للغرفة"""
    if room not in ROOM_USERS_CACHE:
        ROOM_USERS_CACHE[room] = {}
    
    ROOM_USERS_CACHE[room][username] = {
        "join_time": time.time(),
        "status": "active"
    }

async def track_user_leave(room, username):
    """تسجيل خروج مستخدم من الغرفة"""
    if room in ROOM_USERS_CACHE and username in ROOM_USERS_CACHE[room]:
        del ROOM_USERS_CACHE[room][username]






async def handle_treasure_hunt_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر البحث عن الكنوز"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # عرض أماكن البحث
    if msg == "كنوز":
        locations_msg = """
   🏆 **رحلة البحث عن الكنوز** 🏆
   🎯 اختر مكاناً للبحث:
"""
        for i, location in enumerate(TREASURE_HUNT["locations"], 1):
            locations_msg += f"""
   **{i}.** {location['name']}
       📊 الصعوبة: {location['difficulty']}
       ⏱️ المدة: {location['time_required']} ثانية
       📝 {location['description']}
"""
        locations_msg += """
   ⏳ **وقت الانتظار:** 5 دقائق بين الرحلات
   💡 **للبدء:** اكتب `رحلة [رقم المكان]`
🗺️━━━━━━━━━━━━━━━━━━━━🗺️
        """
        
        await send_group_msg(ws, room, locations_msg)
        return
    
    # بدء رحلة
    elif msg.startswith("رحلة "):
        try:
            location_num = int(msg.split(" ")[1].strip())
            
            if location_num < 1 or location_num > len(TREASURE_HUNT["locations"]):
                await send_group_msg(ws, room, f"⚠️ رقم المكان يجب أن يكون بين 1 و {len(TREASURE_HUNT['locations'])}")
                return
            
            location = TREASURE_HUNT["locations"][location_num-1]
            
            # التحقق من وجود رحلة نشطة
            if frm in ACTIVE_TREASURE_HUNTS:
                await send_group_msg(ws, room, "⚠️ لديك رحلة نشطة بالفعل!")
                return
            
            # التحقق من الطاقة
            if frm not in USER_ENERGY:
                USER_ENERGY[frm] = {"energy": 100, "last_refill": time.time()}
            
            if USER_ENERGY[frm]["energy"] < TREASURE_HUNT["energy_cost"]:
                await send_group_msg(ws, room, 
                    f"⚡ طاقتك غير كافية!\n"
                    f"🔋 طاقتك: {USER_ENERGY[frm]['energy']}\n"
                    f"⚡ المطلوب: {TREASURE_HUNT['energy_cost']}"
                )
                return
            
            # خصم الطاقة
            USER_ENERGY[frm]["energy"] -= TREASURE_HUNT["energy_cost"]
            
            # بدء الرحلة
            ACTIVE_TREASURE_HUNTS[frm] = {
                "location": location,
                "start_time": time.time(),
                "status": "active",
                "room": room,
                "bot": bot_username
            }
            
            start_message = f"""
⛵━━━━━━━━━━━━━━━━━━━━⛵
   🚀 **بدأت الرحلة!** 🚀
   
   👤 المستكشف: @{frm}
   🗺️ المكان: {location['name']}
   ⏱️ المدة: {location['time_required']} ثانية
   📊 الصعوبة: {location['difficulty']}
   ⚡ الطاقة المستهلكة: {TREASURE_HUNT['energy_cost']}
   
   🔍 جاري البحث عن الكنوز...
   ⏳ عدنا بعد {location['time_required']} ثانية!
⛵━━━━━━━━━━━━━━━━━━━━⛵
            """
            
            await send_group_msg(ws, room, start_message)
            
            # بدء مؤتمر الانتهاء
            asyncio.create_task(complete_treasure_hunt(frm))
            
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في بدء الرحلة: {str(e)}")
    
    # عرض الطاقة
    elif msg == "طاقتي":
        if frm not in USER_ENERGY:
            USER_ENERGY[frm] = {"energy": 100, "last_refill": time.time()}
        
        # تعبئة الطاقة مع الوقت
        current_time = time.time()
        if current_time - USER_ENERGY[frm]["last_refill"] > 3600:  # ساعة
            hours_passed = int((current_time - USER_ENERGY[frm]["last_refill"]) / 3600)
            energy_to_add = min(hours_passed * 20, 100 - USER_ENERGY[frm]["energy"])
            USER_ENERGY[frm]["energy"] += energy_to_add
            USER_ENERGY[frm]["last_refill"] = current_time
        
        energy_msg = f"""
⚡━━━━━━━━━━━━━━━━━━━━⚡
   🔋 **معلومات طاقتك** 🔋
   
   👤 المستخدم: @{frm}
   
   📊 **الحالة:**
   ├─ ⚡ الطاقة الحالية: {USER_ENERGY[frm]['energy']}/100
   ├─ 🔄 تزداد كل ساعة: +20 طاقة
   └─ ⏱️ التعبئة التالية: بعد {3600 - int((time.time() - USER_ENERGY[frm]['last_refill']))} ثانية
   
   🗺️ **للرحلات:**
   ├─ كل رحلة تستهلك: 10 طاقة
   └─ يمكنك القيام: {USER_ENERGY[frm]['energy'] // 10} رحلة
   
   💡 **نصيحة:** استخدم الطاقة بحكمة!
⚡━━━━━━━━━━━━━━━━━━━━⚡
        """
        
        await send_group_msg(ws, room, energy_msg)
    
    # حالة رحلتي
    elif msg == "رحلتي":
        if frm not in ACTIVE_TREASURE_HUNTS:
            await send_group_msg(ws, room, "⚠️ ليس لديك رحلة نشطة حالياً")
            return
        
        hunt = ACTIVE_TREASURE_HUNTS[frm]
        elapsed = int(time.time() - hunt["start_time"])
        remaining = max(0, hunt["location"]["time_required"] - elapsed)
        
        status_msg = f"""
🗺️━━━━━━━━━━━━━━━━━━━━🗺️
   📍 **حالة رحلتك** 📍
   
   👤 المستكشف: @{frm}
   🗺️ المكان: {hunt['location']['name']}
   ⏱️ الوقت المنقضي: {elapsed} ثانية
   ⏳ الوقت المتبقي: {remaining} ثانية
   📊 التقدم: {(elapsed / hunt['location']['time_required']) * 100:.1f}%
   
   🔍 **تفاصيل المهمة:**
   {hunt['location']['description']}
   
   💎 **الجوائز المتوقعة:**
   • نقاط: {hunt['location']['rewards'][0]['min']}-{hunt['location']['rewards'][0]['max']}
   • هدايا: فرصة {hunt['location']['rewards'][1]['chance']}%
   • خبرة: {hunt['location']['rewards'][2]['min']}-{hunt['location']['rewards'][2]['max']}
🗺️━━━━━━━━━━━━━━━━━━━━🗺️
        """
        
        await send_group_msg(ws, room, status_msg)



async def handle_skills_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر نظام المهارات"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # عرض المهارات
    if msg == "مهارات":
        skills_msg = """
💡 **كيف تعمل:**
• تستطيع تطوير مهاراتك
• كل مهارة تعطيك ميزة خاصة
• تحتاج نقاط لتطوير المهارات

"""
        for skill in SKILLS_SYSTEM["skills"]:
            user_skill = USER_SKILLS.get(frm, {}).get(str(skill["id"]), {"level": 0, "xp": 0})
            
            skills_msg += f"""
   **{skill['id']}.** {skill['name']}
       📝 {skill['description']}
       📊 مستواك: {user_skill['level']}/{skill['max_level']}
       💰 التكلفة للتطوير: {skill['cost_per_level'] * (user_skill['level'] + 1)} نقطة
       ⚡ المكافأة: +{skill['bonus_per_level'] * 100}% لكل مستوى
"""
        skills_msg += """
   • `طور مهارة [رقم]` - تطوير مهارة
   • `مهاراتي` - عرض مهاراتك
   • `مستواي` - عرض مستواك العام
🎯━━━━━━━━━━━━━━━━━━━━🎯
        """
        
        await send_group_msg(ws, room, skills_msg)
        return
    
    # تطوير مهارة
    elif msg.startswith("طور مهارة "):
        try:
            skill_id = int(msg.split(" ")[2].strip())
            
            if skill_id < 1 or skill_id > len(SKILLS_SYSTEM["skills"]):
                await send_group_msg(ws, room, f"⚠️ رقم المهارة يجب أن يكون بين 1 و {len(SKILLS_SYSTEM['skills'])}")
                return
            
            skill = SKILLS_SYSTEM["skills"][skill_id-1]
            
            # الحصول على مستوى المستخدم الحالي
            if frm not in USER_SKILLS:
                USER_SKILLS[frm] = {}
            if str(skill_id) not in USER_SKILLS[frm]:
                USER_SKILLS[frm][str(skill_id)] = {"level": 0, "xp": 0}
            
            user_skill = USER_SKILLS[frm][str(skill_id)]
            
            # التحقق من الحد الأقصى
            if user_skill["level"] >= skill["max_level"]:
                await send_group_msg(ws, room, f"🎉 وصلت للحد الأقصى لمهارة {skill['name']}!")
                return
            
            # حساب التكلفة
            cost = skill["cost_per_level"] * (user_skill["level"] + 1)
            
            # التحقق من النقاط
            user_points = get_user_points(frm)
            if user_points < cost:
                await send_group_msg(ws, room,
                    f"💸 نقاطك غير كافية!\n"
                    f"💰 رصيدك: {user_points} نقطة\n"
                    f"💎 المطلوب: {cost} نقطة"
                )
                return
            
            # خصم النقاط وتطوير المهارة
            update_user_points(frm, -cost, "skill_upgrade")
            user_skill["level"] += 1
            
            # إضافة خبرة
            user_skill["xp"] += 10
            
            upgrade_msg = f"""
✨━━━━━━━━━━━━━━━━━━━━✨
   ⚡ **تم تطوير المهارة!** ⚡
   
   👤 اللاعب: @{frm}
   🎯 المهارة: {skill['name']}
   📊 المستوى الجديد: {user_skill['level']}/{skill['max_level']}
   💰 التكلفة: {cost} نقطة
   ⚡ المكافأة: +{skill['bonus_per_level'] * 100}% {skill['description'].split()[-1]}
   
   💎 **الإجمالي:**
   └─ +{(user_skill['level'] * skill['bonus_per_level']) * 100:.1f}% مكافأة تراكمية
✨━━━━━━━━━━━━━━━━━━━━✨
            """
            
            await send_group_msg(ws, room, upgrade_msg)
            
            # حفظ المهارات
            save_skills_data()
            
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في تطوير المهارة: {str(e)}")
    
    # مهاراتي
    elif msg == "مهاراتي":
        if frm not in USER_SKILLS or not USER_SKILLS[frm]:
            await send_group_msg(ws, room, "📭 لم تطور أي مهارات بعد")
            return
        
        my_skills_msg = """
🎓━━━━━━━━━━━━━━━━━━━━🎓
   📚 **مهارات @{frm}** 📚
   
   📊 **الإحصائيات:**
"""
        
        total_levels = 0
        total_xp = 0
        
        for skill_id, skill_data in USER_SKILLS[frm].items():
            skill_info = next((s for s in SKILLS_SYSTEM["skills"] if str(s["id"]) == skill_id), None)
            if skill_info:
                total_levels += skill_data["level"]
                total_xp += skill_data["xp"]
                
                my_skills_msg += f"""
   {skill_info['name']}
       📊 المستوى: {skill_data['level']}/{skill_info['max_level']}
       ⭐ الخبرة: {skill_data['xp']}
       ⚡ المكافأة: +{(skill_data['level'] * skill_info['bonus_per_level']) * 100:.1f}%
"""
        
        # حساب المستوى العام
        overall_level = total_levels // len(USER_SKILLS[frm]) if USER_SKILLS[frm] else 0
        
        my_skills_msg += f"""
   🏆 **المستوى العام:**
   ├─ ⭐ المستوى: {overall_level}
   ├─ 📊 المهارات المطورة: {len(USER_SKILLS[frm])}
   ├─ ⚡ إجمالي المكافآت: +{(total_levels * 0.05) * 100:.1f}%
   └─ 💎 النقاط المستثمرة: {total_xp * 5}
   
   💡 استمر في التطوير!
🎓━━━━━━━━━━━━━━━━━━━━🎓
        """
        
        await send_group_msg(ws, room, my_skills_msg)
    
    # مستواي
    elif msg == "مستواي":
        if frm not in USER_SKILLS or not USER_SKILLS[frm]:
            overall_level = 0
            total_xp = 0
        else:
            total_levels = sum(skill["level"] for skill in USER_SKILLS[frm].values())
            total_xp = sum(skill["xp"] for skill in USER_SKILLS[frm].values())
            overall_level = total_levels // len(USER_SKILLS[frm])
        
        level_title = ""
        if overall_level < 5:
            level_title = "مبتدئ 👶"
        elif overall_level < 10:
            level_title = "متوسط 📈"
        elif overall_level < 15:
            level_title = "محترف 🎯"
        elif overall_level < 20:
            level_title = "خبير 🏆"
        else:
            level_title = "أسطورة 👑"
        
        level_msg = f"""
🏅━━━━━━━━━━━━━━━━━━━━🏅
   ⭐ **مستواك العام** ⭐
   
   👤 اللاعب: @{frm}
   
   🏆 **التقييم:** {level_title}
   📊 **المستوى:** {overall_level}
   ⚡ **الخبرة:** {total_xp}
   🎯 **المهارات:** {len(USER_SKILLS.get(frm, {}))}
   
   📈 **التقدم:**
   └─ {overall_level * 5}% من الطريق إلى القمة
   
   💎 استمر في التطور!
🏅━━━━━━━━━━━━━━━━━━━━🏅
        """
        
        await send_group_msg(ws, room, level_msg)# أضف في الثوابت
ACHIEVEMENTS_SYSTEM = {
    "achievements": [
        {
            "id": 1,
            "name": "🎯 المبتدئ",
            "description": "اربح أول 1000 نقطة",
            "condition": {"type": "points", "threshold": 1000},
            "reward": {"points": 500, "gift_id": 1}
        },
        {
            "id": 2,
            "name": "💰 التاجر الذكي",
            "description": "استثمر في 5 أراضي مختلفة",
            "condition": {"type": "lands", "threshold": 5},
            "reward": {"points": 1000, "gift_id": 5}
        },
        {
            "id": 3,
            "name": "🐉 صياد التنين",
            "description": "اصطد تنيناً لأول مرة",
            "condition": {"type": "dragon_hunt", "threshold": 1},
            "reward": {"points": 2000, "gift_id": 16}
        },
        {
            "id": 4,
            "name": "🎁 القلب الطيب",
            "description": "أرسل 10 هدايا",
            "condition": {"type": "gifts_sent", "threshold": 10},
            "reward": {"points": 1500, "gift_id": 4}
        },
        {
            "id": 5,
            "name": "🗺️ المستكشف الشجاع",
            "description": "أكمل 5 رحلات بحث",
            "condition": {"type": "treasure_hunts", "threshold": 5},
            "reward": {"points": 2500, "gift_id": 20}
        },
        {
            "id": 6,
            "name": "⚔️ المحارب الأسطوري",
            "description": "اربح 10 حروب",
            "condition": {"type": "wars_won", "threshold": 10},
            "reward": {"points": 3000, "gift_id": 30}
        },
        {
            "id": 7,
            "name": "🎯 سيد المهارات",
            "description": "طور 3 مهارات للمستوى 10",
            "condition": {"type": "skills_level_10", "threshold": 3},
            "reward": {"points": 4000, "gift_id": 23}
        },
        {
            "id": 8,
            "name": "👑 الملك",
            "description": "احصل على 10000 نقطة",
            "condition": {"type": "points", "threshold": 10000},
            "reward": {"points": 5000, "gift_id": 20}
        }
    ]
}

USER_ACHIEVEMENTS = {}  # {username: [{"achievement_id": int, "earned_at": timestamp, "reward_claimed": bool}]}



async def handle_achievements_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر نظام الإنجازات"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # عرض الإنجازات
    if msg == "إنجازات":
        achievements_msg = """
🏆━━━━━━━━━━━━━━━━━━━━🏆
   🎯 **نظام الإنجازات** 🎯
   
   💡 **كيف تعمل:**
   • إكمال المهام يكسبك إنجازات
   • كل إنجاز يعطيك مكافآت قيمة
   • يمكنك تتبع تقدمك
   
   📋 **الإنجازات المتاحة:**
"""
        
        for achievement in ACHIEVEMENTS_SYSTEM["achievements"]:
            # التحقق إذا تم إكماله
            completed = False
            if frm in USER_ACHIEVEMENTS:
                completed = any(a["achievement_id"] == achievement["id"] for a in USER_ACHIEVEMENTS[frm])
            
            status = "✅ مكتمل" if completed else "⏳ قيد التقدم"
            
            achievements_msg += f"""
   **{achievement['id']}.** {achievement['name']}
       📝 {achievement['description']}
       🏆 الحالة: {status}
       💰 المكافأة: {achievement['reward']['points']} نقطة + هدية
"""
        
        achievements_msg += """
   💎 **الأوامر:**
   • `إنجازاتي` - عرض إنجازاتك
   • `تقدمي` - عرض تقدمك في الإنجازات
   • `مكافأة [رقم]` - استلام مكافأة إنجاز
🏆━━━━━━━━━━━━━━━━━━━━🏆
        """
        
        await send_group_msg(ws, room, achievements_msg)
        return
    
    # إنجازاتي
    elif msg == "إنجازاتي":
        if frm not in USER_ACHIEVEMENTS or not USER_ACHIEVEMENTS[frm]:
            await send_group_msg(ws, room, "📭 لم تكمل أي إنجازات بعد")
            return
        
        my_achievements_msg = """
🏅━━━━━━━━━━━━━━━━━━━━🏅
   🎖️ **إنجازات @{frm}** 🎖️
   
   📊 **الإحصائيات:**
   ├─ ✅ المكتملة: {len(USER_ACHIEVEMENTS[frm])}
   ├─ ⏳ المتبقية: {len(ACHIEVEMENTS_SYSTEM['achievements']) - len(USER_ACHIEVEMENTS[frm])}
   └─ 💰 إجمالي النقاط: {sum(a['reward']['points'] for a in ACHIEVEMENTS_SYSTEM['achievements'] if any(ua['achievement_id'] == a['id'] for ua in USER_ACHIEVEMENTS[frm]))}
   
   🏆 **إنجازاتك المكتملة:**
"""
        
        for user_achievement in USER_ACHIEVEMENTS[frm]:
            achievement = next(a for a in ACHIEVEMENTS_SYSTEM["achievements"] if a["id"] == user_achievement["achievement_id"])
            
            earned_date = datetime.fromtimestamp(user_achievement["earned_at"]).strftime("%Y-%m-%d")
            reward_status = "✅ مأخوذة" if user_achievement.get("reward_claimed", False) else "💎 جاهزة"
            
            my_achievements_msg += f"""
   {achievement['name']}
       📅 التاريخ: {earned_date}
       🎁 المكافأة: {reward_status}
"""
        
        my_achievements_msg += "━━━━━━━━━━━━━━━━━━━━"
        
        await send_group_msg(ws, room, my_achievements_msg)
    
    # تقدمي
    elif msg == "تقدمي":
        progress_msg = """
📊━━━━━━━━━━━━━━━━━━━━📊
   📈 **تقدمك في الإنجازات** 📈
   
   👤 اللاعب: @{frm}
   
   🎯 **حالة التقدم:**
"""
        
        total_achievements = len(ACHIEVEMENTS_SYSTEM["achievements"])
        completed = len(USER_ACHIEVEMENTS.get(frm, []))
        percentage = (completed / total_achievements) * 100
        
        # عرض شريط التقدم
        progress_bar = "[" + "█" * int(percentage / 10) + "░" * (10 - int(percentage / 10)) + "]"
        
        progress_msg += f"""
   {progress_bar} {percentage:.1f}%
   ✅ المكتملة: {completed}/{total_achievements}
   
   📋 **التفاصيل:**
"""
        
        for achievement in ACHIEVEMENTS_SYSTEM["achievements"]:
            completed = frm in USER_ACHIEVEMENTS and any(a["achievement_id"] == achievement["id"] for a in USER_ACHIEVEMENTS[frm])
            icon = "✅" if completed else "⏳"
            
            progress_msg += f"   {icon} {achievement['name']}\n"
        
        progress_msg += """
   💡 **لإكمال المزيد:**
   ↳ استمر في اللعب وتحدي نفسك!
📊━━━━━━━━━━━━━━━━━━━━📊
        """
        
        await send_group_msg(ws, room, progress_msg)
    
    # استلام مكافأة
    elif msg.startswith("مكافأة "):
        try:
            achievement_id = int(msg.split(" ")[1].strip())
            
            if achievement_id < 1 or achievement_id > len(ACHIEVEMENTS_SYSTEM["achievements"]):
                await send_group_msg(ws, room, f"⚠️ رقم الإنجاز يجب أن يكون بين 1 و {len(ACHIEVEMENTS_SYSTEM['achievements'])}")
                return
            
            # التحقق من الإنجاز
            if frm not in USER_ACHIEVEMENTS or not any(a["achievement_id"] == achievement_id for a in USER_ACHIEVEMENTS[frm]):
                await send_group_msg(ws, room, "⚠️ لم تكمل هذا الإنجاز بعد!")
                return
            
            # التحقق من استلام المكافأة
            user_achievement = next(a for a in USER_ACHIEVEMENTS[frm] if a["achievement_id"] == achievement_id)
            
            if user_achievement.get("reward_claimed", False):
                await send_group_msg(ws, room, "⚠️ لقد استلمت مكافأة هذا الإنجاز مسبقاً")
                return
            
            achievement = next(a for a in ACHIEVEMENTS_SYSTEM["achievements"] if a["id"] == achievement_id)
            
            # منح المكافأة
            reward_points = achievement["reward"]["points"]
            gift_id = achievement["reward"]["gift_id"]
            
            update_user_points(frm, reward_points, "achievement_reward")
            
            # تحديث حالة المكافأة
            user_achievement["reward_claimed"] = True
            
            # إرسال رسالة المكافأة
            reward_msg = f"""
🎉━━━━━━━━━━━━━━━━━━━━🎉
   💰 **تهانينا! مكافأة إنجاز** 💰
   
   👤 اللاعب: @{frm}
   🏆 الإنجاز: {achievement['name']}
   📝 {achievement['description']}
   
   🎁 **المكافآت:**
   ├─ 💎 النقاط: +{reward_points} نقطة
   ├─ 🎁 الهدية: {GIFT_SYSTEM['gifts'][gift_id-1]['name']}
   └─ ⭐ الرصيد الجديد: {get_user_points(frm)} نقطة
   
   ✨ استمر في التميز!
🎉━━━━━━━━━━━━━━━━━━━━🎉
            """
            
            await send_group_msg(ws, room, reward_msg)
            
            # حفظ الإنجازات
            save_achievements_data()
            
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في استلام المكافأة: {str(e)}")



# أضف هذه الدوال في الملف

def save_gifts_data():
    """حفظ بيانات الهدايا"""
    try:
        gifts_file = "gifts_data.json"
        data = {
            "user_gifts": USER_GIFTS,
            "user_energy": USER_ENERGY
        }
        with open(gifts_file, 'w', encoding='utf-8') as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات الهدايا")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات الهدايا: {e}")

def load_gifts_data():
    """تحميل بيانات الهدايا"""
    try:
        gifts_file = "gifts_data.json"
        if os.path.exists(gifts_file):
            with open(gifts_file, 'r', encoding='utf-8') as f:
                data = json.load(f)
                global USER_GIFTS, USER_ENERGY
                USER_GIFTS = data.get("user_gifts", {})
                USER_ENERGY = data.get("user_energy", {})
            print("✅ تم تحميل بيانات الهدايا")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات الهدايا: {e}")

def save_skills_data():
    """حفظ بيانات المهارات"""
    try:
        skills_file = "skills_data.json"
        with open(skills_file, 'w', encoding='utf-8') as f:
            json.dump(USER_SKILLS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات المهارات")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات المهارات: {e}")

def load_skills_data():
    """تحميل بيانات المهارات"""
    try:
        skills_file = "skills_data.json"
        if os.path.exists(skills_file):
            with open(skills_file, 'r', encoding='utf-8') as f:
                global USER_SKILLS
                USER_SKILLS = json.load(f)
            print("✅ تم تحميل بيانات المهارات")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات المهارات: {e}")

def save_achievements_data():
    """حفظ بيانات الإنجازات"""
    try:
        achievements_file = "achievements_data.json"
        with open(achievements_file, 'w', encoding='utf-8') as f:
            json.dump(USER_ACHIEVEMENTS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ بيانات الإنجازات")
    except Exception as e:
        print(f"❌ خطأ في حفظ بيانات الإنجازات: {e}")

def load_achievements_data():
    """تحميل بيانات الإنجازات"""
    try:
        achievements_file = "achievements_data.json"
        if os.path.exists(achievements_file):
            with open(achievements_file, 'r', encoding='utf-8') as f:
                global USER_ACHIEVEMENTS
                USER_ACHIEVEMENTS = json.load(f)
            print("✅ تم تحميل بيانات الإنجازات")
    except Exception as e:
        print(f"❌ خطأ في تحميل بيانات الإنجازات: {e}")


async def auto_refill_energy():
    """تعبئة الطاقة التلقائية للمستخدمين"""
    while True:
        try:
            current_time = time.time()
            
            for username, energy_data in USER_ENERGY.items():
                # إذا مرت ساعة منذ آخر تعبئة
                if current_time - energy_data["last_refill"] > 3600:
                    hours_passed = int((current_time - energy_data["last_refill"]) / 3600)
                    energy_to_add = min(hours_passed * 20, 100 - energy_data["energy"])
                    
                    if energy_to_add > 0:
                        energy_data["energy"] += energy_to_add
                        energy_data["last_refill"] = current_time
            
            # حفظ البيانات كل 5 دقائق
            save_gifts_data()
            await asyncio.sleep(300)  # 5 دقائق
            
        except Exception as e:
            print(f"❌ خطأ في تعبئة الطاقة التلقائية: {str(e)}")
            await asyncio.sleep(60)



async def handle_master_special_commands(ws, data, bot_username, is_silent):
    """أوامر خاصة للماسترين وملاك البوت"""
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر
    if not await is_room_master(frm, bot_username, room):
        return
    
    # إضافة نقاط للمستخدم
    if msg.startswith("+p@"):
        try:
            parts = msg.split("@")
            if len(parts) >= 3:
                target_user = parts[1].strip()
                points = int(parts[2].strip())
                
                if points > 0 and points <= 10000:  # حد أقصى 10000 نقطة
                    new_points = update_user_points(target_user, points, "master_reward")
                    
                    reward_msg = f"""
💰━━━━━━━━━━━━━━━━━━━━💰
   🎁 **مكافأة إدارية** 🎁
   
   👤 المستفيد: @{target_user}
   👑 المانح: @{frm}
   💎 المبلغ: +{points} نقطة
   📊 الرصيد الجديد: {new_points} نقطة
   
   ⭐ شكراً لتميزك!
💰━━━━━━━━━━━━━━━━━━━━💰
                    """
                    
                    await send_group_msg(ws, room, reward_msg)
                else:
                    await send_group_msg(ws, room, "⚠️ المبلغ يجب أن يكون بين 1 و 10000 نقطة")
                    
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # إهداء هدية خاصة
    elif msg.startswith("+g@"):
        try:
            parts = msg.split("@")
            if len(parts) >= 4:
                target_user = parts[1].strip()
                gift_name = parts[2].strip()
                message = parts[3].strip()
                
                special_gifts = {
                    "👑": "تاج الملك",
                    "🏆": "كأس البطولة",
                    "💎": "ماسة نادرة",
                    "⭐": "نجمة الشرف",
                    "🎖️": "ميدالية التميز"
                }
                
                if gift_name in special_gifts:
                    gift_msg = f"""
🎖️━━━━━━━━━━━━━━━━━━━━🎖️
   🏅 **هدية شرفية** 🏅
   
   👤 المكرم: @{target_user}
   👑 المانح: @{frm}
   🎁 الهدية: {gift_name} {special_gifts[gift_name]}
   💌 الرسالة: {message}
   
   ✨ تكريماً لتميزك وإسهاماتك!
🎖️━━━━━━━━━━━━━━━━━━━━🎖️
                    """
                    
                    await send_group_msg(ws, room, gift_msg)
                    
                    # إضافة نقاط كهدية
                    update_user_points(target_user, 500, "special_gift")
                else:
                    await send_group_msg(ws, room, "⚠️ الهدية غير متاحة")
                    
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # إعلان مميز
    elif msg.startswith("announce@"):
        try:
            announcement = msg.split("@", 1)[1]
            
            special_announcement = f"""
📢━━━━━━━━━━━━━━━━━━━━━━━━━━━━📢
   ⭐ **إعلان رسمي** ⭐
   
   👑 من الإدارة: @{frm}
   🏠 الغرفة: {room}
   🕒 الوقت: {datetime.now().strftime("%H:%M:%S")}
   
   💬 **الرسالة:**
   {announcement}
   
   📌 هذا إعلان رسمي من إدارة البوت
   💖 شكراً لانتباهكم
📢━━━━━━━━━━━━━━━━━━━━━━━━━━━━📢
            """
            
            await send_group_msg(ws, room, special_announcement)
            
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # تفعيل حدث خاص
    elif msg.startswith("event@"):
        try:
            event_type = msg.split("@", 1)[1].strip().lower()
            
            events = {
                "double": "🎉 **مضاعفة النقاط مفعلة!** 🎉\nجميع النقاط المكتسبة ستصبح ضعفين لمدة ساعة!",
                "gift": "🎁 **عيد الهدايا!** 🎁\nجميع الهدايا أصبحت بنصف السعر لمدة ساعة!",
                "xp": "⚡ **مضاعفة الخبرة!** ⚡\nجميع الخبرات المكتسبة تضاعف لمدة ساعة!",
                "energy": "🔋 **طاقة غير محدودة!** 🔋\nالرحلات لا تستهلك طاقة لمدة ساعة!"
            }
            
            if event_type in events:
                event_msg = f"""
🎊━━━━━━━━━━━━━━━━━━━━🎊
   🚀 **حدث خاص مفعل!** 🚀
   
   👤 المنشئ: @{frm}
   🎯 الحدث: {event_type}
   ⏰ المدة: 60 دقيقة
   
   📋 **التفاصيل:**
   {events[event_type]}
   
   ⏳ ينتهي في: {datetime.now().strftime("%H:%M")}
🎊━━━━━━━━━━━━━━━━━━━━🎊
                """
                
                await send_group_msg(ws, room, event_msg)
                
                # بدء مؤقت الحدث
                asyncio.create_task(event_timer(event_type, room, bot_username, 3600))
            else:
                await send_group_msg(ws, room, "⚠️ نوع الحدث غير متاح")
                
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ: {str(e)}")
    
    # عرض إحصائيات متقدمة
    elif msg == "stats@advanced":
        # جمع الإحصائيات
        total_users = len(load_points_data())
        active_today = len([u for u, data in USER_ENERGY.items() if time.time() - data.get("last_refill", 0) < 86400])
        total_gifts = sum(len(data.get("sent", [])) for data in USER_GIFTS.values())
        total_points = sum(data.get("points", 0) for data in load_points_data().values())
        
        stats_msg = f"""
📈━━━━━━━━━━━━━━━━━━━━━━━━━━━━📈
   📊 **إحصائيات النظام المتقدمة** 📊
   
   👑 مقدم الطلب: @{frm}
   🏠 الغرفة: {room}
   📅 التاريخ: {datetime.now().strftime("%Y-%m-%d")}
   
   👥 **المستخدمين:**
   ├─ 👤 الإجمالي: {total_users} مستخدم
   ├─ 🟢 النشطين اليوم: {active_today} مستخدم
   └─ 📊 نسبة النشاط: {(active_today / total_users * 100) if total_users > 0 else 0:.1f}%
   
   🎁 **الهدايا:**
   ├─ 🎀 المرسلة: {total_gifts} هدية
   ├─ 💰 متوسط القيمة: {total_gifts // max(1, len(USER_GIFTS)) if USER_GIFTS else 0} نقطة
   └─ 💝 المستخدمين النشطين: {len(USER_GIFTS)} مستخدم
   
   💎 **النقاط:**
   ├─ ⭐ الإجمالي: {total_points:,} نقطة
   ├─ 📈 المتوسط لكل مستخدم: {total_points // max(1, total_users)} نقطة
   └─ 🏆 أعلى رصيد: {max((data.get('points', 0) for data in load_points_data().values()), default=0):,} نقطة
   
   🏅 **الإنجازات:**
   ├─ 🏆 المكتملة: {sum(len(achievements) for achievements in USER_ACHIEVEMENTS.values())}
   ├─ ⭐ متوسط الإنجازات: {sum(len(achievements) for achievements in USER_ACHIEVEMENTS.values()) // max(1, len(USER_ACHIEVEMENTS))}
   └─ 📊 نسبة الإنجاز: {(sum(len(achievements) for achievements in USER_ACHIEVEMENTS.values()) / (len(ACHIEVEMENTS_SYSTEM['achievements']) * len(USER_ACHIEVEMENTS)) * 100) if USER_ACHIEVEMENTS else 0:.1f}%
   
   ⚡ **النظام:**
   └─ 🤖 البوتات النشطة: {len(BOT_WS)} / {len(SUB_BOTS)}
📈━━━━━━━━━━━━━━━━━━━━━━━━━━━━📈
        """
        
        await send_group_msg(ws, room, stats_msg)



async def event_timer(event_type, room, bot_username, duration):
    """مؤقت لإنهاء الأحداث الخاصة"""
    try:
        await asyncio.sleep(duration)
        
        ws = get_ws_for_bot(bot_username)
        if ws:
            end_message = f"""
⏰━━━━━━━━━━━━━━━━━━━━⏰
   🏁 **انتهى الحدث الخاص** 🏁
   
   🎯 الحدث: {event_type}
   🏠 الغرفة: {room}
   🕒 انتهى في: {datetime.now().strftime("%H:%M:%S")}
   
   💖 شكراً لمشاركتكم!
   ⭐ نتطلع لأحداث قادمة!
⏰━━━━━━━━━━━━━━━━━━━━⏰
            """
            
            await send_group_msg(ws, room, end_message)
            
    except Exception as e:
        print(f"❌ خطأ في مؤقت الحدث: {str(e)}")


async def complete_treasure_hunt(username):
    """إكمال رحلة البحث عن الكنوز"""
    try:
        if username not in ACTIVE_TREASURE_HUNTS:
            return
        
        hunt = ACTIVE_TREASURE_HUNTS[username]
        
        # انتظار مدة الرحلة
        await asyncio.sleep(hunt["location"]["time_required"])
        
        if username not in ACTIVE_TREASURE_HUNTS:
            return
        
        # حساب المكافآت
        rewards = []
        total_points = 0
        
        for reward_info in hunt["location"]["rewards"]:
            if reward_info["type"] == "coins":
                points = random.randint(reward_info["min"], reward_info["max"])
                total_points += points
                rewards.append(f"💰 {points} نقطة")
                
                # تطبيق مهارة المستكشف إذا كانت موجودة
                if username in USER_SKILLS and "5" in USER_SKILLS[username]:
                    skill_level = USER_SKILLS[username]["5"]["level"]
                    bonus = skill_level * SKILLS_SYSTEM["skills"][4]["bonus_per_level"]
                    points += int(points * bonus)
                    rewards.append(f"⚡ +{int(points * bonus)} (مهارة المستكشف)")
                
                update_user_points(username, points, "treasure_hunt")
                
            elif reward_info["type"] == "gift":
                if random.randint(1, 100) <= reward_info["chance"]:
                    gift = GIFT_SYSTEM["gifts"][reward_info["id"]-1]
                    rewards.append(f"🎁 {gift['symbol']} {gift['name']}")
                    
                    # تحديث سجل الهدايا
                    if username not in USER_GIFTS:
                        USER_GIFTS[username] = {"sent": [], "received": [], "last_gift_time": 0}
                    
                    USER_GIFTS[username]["received"].append({
                        "from": "system",
                        "gift": gift,
                        "time": time.time()
                    })
                    
            elif reward_info["type"] == "xp":
                xp = random.randint(reward_info["min"], reward_info["max"])
                rewards.append(f"⭐ {xp} خبرة")
                
                # تحديث خبرة المهارات
                if username not in USER_SKILLS:
                    USER_SKILLS[username] = {}
                if "5" not in USER_SKILLS[username]:
                    USER_SKILLS[username]["5"] = {"level": 0, "xp": 0}
                
                USER_SKILLS[username]["5"]["xp"] += xp
        
        # إرسال رسالة النتائج
        ws = get_ws_for_bot(hunt["bot"])
        if ws:
            result_message = f"""
🎉━━━━━━━━━━━━━━━━━━━━🎉
   🏆 **عودة ناجحة من الرحلة!** 🏆
   
   👤 المستكشف: @{username}
   🗺️ المكان: {hunt['location']['name']}
   ⏱️ المدة: {hunt['location']['time_required']} ثانية
   📊 الصعوبة: {hunt['location']['difficulty']}
   
   💎 **الكنوز المكتشفة:**
   {chr(10).join(['   ├─ ' + r for r in rewards])}
   
   📈 **الإجمالي:**
   └─ 🎖️ +{total_points} نقطة
   
   ⭐ رحلة موفقة!
🎉━━━━━━━━━━━━━━━━━━━━🎉
            """
            
            await send_group_msg(ws, hunt["room"], result_message)
        
        # حذف الرحلة النشطة
        del ACTIVE_TREASURE_HUNTS[username]
        
        # التحقق من الإنجازات
        await check_achievements_progress(username, "treasure_hunts")
        
    except Exception as e:
        print(f"❌ خطأ في إكمال رحلة الكنوز: {str(e)}")


async def check_achievements_progress(username, achievement_type):
    """التحقق من تقدم الإنجازات"""
    try:
        # نقاط المستخدم
        user_points = get_user_points(username)
        
        # عدد الأراضي
        investment_data = load_investment_data()
        user_lands = len(investment_data.get(username, {}).get("lands", []))
        
        # عدد هدايا الصيد
        dragon_wins = 0
        points_data = load_points_data()
        if username in points_data and "dragon_hunt" in points_data[username].get("games", {}):
            dragon_wins = points_data[username]["games"]["dragon_hunt"].get("wins", 0)
        
        # عدد الهدايا المرسلة
        gifts_sent = len(USER_GIFTS.get(username, {}).get("sent", []))
        
        # عدد الرحلات المكتملة
        treasure_hunts = len([h for h in ACTIVE_TREASURE_HUNTS.values() if h.get("user") == username])
        
        # عدد الحروب الفائزة
        wars_won = 0
        if username in points_data and "war" in points_data[username].get("games", {}):
            wars_won = points_data[username]["games"]["war"].get("wins", 0)
        
        # عدد المهارات المستوى 10
        skills_level_10 = 0
        if username in USER_SKILLS:
            skills_level_10 = sum(1 for skill in USER_SKILLS[username].values() if skill["level"] >= 10)
        
        # قائمة الشروط
        conditions = {
            "points": user_points,
            "lands": user_lands,
            "dragon_hunt": dragon_wins,
            "gifts_sent": gifts_sent,
            "treasure_hunts": treasure_hunts,
            "wars_won": wars_won,
            "skills_level_10": skills_level_10
        }
        
        # التحقق من جميع الإنجازات
        for achievement in ACHIEVEMENTS_SYSTEM["achievements"]:
            if achievement["condition"]["type"] in conditions:
                threshold = achievement["condition"]["threshold"]
                current_value = conditions[achievement["condition"]["type"]]
                
                # إذا تحقق الشرط ولم يكسب الإنجاز بعد
                if (current_value >= threshold and 
                    username in USER_ACHIEVEMENTS and 
                    not any(a["achievement_id"] == achievement["id"] for a in USER_ACHIEVEMENTS[username])):
                    
                    # إضافة الإنجاز
                    if username not in USER_ACHIEVEMENTS:
                        USER_ACHIEVEMENTS[username] = []
                    
                    USER_ACHIEVEMENTS[username].append({
                        "achievement_id": achievement["id"],
                        "earned_at": time.time(),
                        "reward_claimed": False
                    })
                    
                    # إرسال إشعار
                    ws = get_ws_for_bot("nearest_bot")  # تحتاج لتحديد البوت
                    if ws:
                        notification = f"""
🏆━━━━━━━━━━━━━━━━━━━━🏆
   ✨ **إنجاز جديد!** ✨
   
   👤 اللاعب: @{username}
   🎯 الإنجاز: {achievement['name']}
   📝 {achievement['description']}
   
   💎 **المكافأة:**
   ├─ ⭐ {achievement['reward']['points']} نقطة
   ├─ 🎁 {GIFT_SYSTEM['gifts'][achievement['reward']['gift_id']-1]['name']}
   └─ 💡 استخدم `مكافأة {achievement['id']}` لاستلام المكافأة
   
   ⭐ تهانينا!
🏆━━━━━━━━━━━━━━━━━━━━🏆
                        """
                        
                        # البحث عن أي غرفة للمستخدم
                        for bot_name, bot_data in SUB_BOTS.items():
                            for room_name in bot_data.get("rooms", {}):
                                try:
                                    bot_ws = get_ws_for_bot(bot_name)
                                    if bot_ws:
                                        await send_group_msg(bot_ws, room_name, notification)
                                        break
                                except:
                                    continue
                            break
                    
                    # حفظ البيانات
                    save_achievements_data()
                    
    except Exception as e:
        print(f"❌ خطأ في التحقق من الإنجازات: {str(e)}")



# أضف في قسم الثوابت
GAME_IMAGES = {
    "war": [
        "https://up6.cc/2026/01/17691369394081.png",
        "https://up6.cc/2026/01/17691369394081.png",
        "https://up6.cc/2026/01/17691369394081.png"
    ],
    "volleyball": [
        "https://example.com/volley1.jpg",
        "https://example.com/volley2.jpg"
    ],
    "dragon": [
        "https://example.com/dragon1.jpg",
        "https://example.com/dragon2.jpg"
    ],
    "treasure": [
        "https://example.com/treasure1.jpg",
        "https://example.com/treasure2.jpg"
    ],
    "dates": [
        "https://example.com/dates1.jpg",
        "https://example.com/dates2.jpg"
    ],
    "company": [
        "https://example.com/company1.jpg",
        "https://example.com/company2.jpg"
    ],
    "race": [
        "https://example.com/race1.jpg",
        "https://example.com/race2.jpg"
    ]
}

# دالة لإرسال الصور حسب نوع اللعبة
async def send_game_image(ws, room, game_type, text=""):
    """إرسال صورة حسب نوع اللعبة"""
    try:
        if game_type in GAME_IMAGES:
            image_url = random.choice(GAME_IMAGES[game_type])
            
            # إرسال الصورة أولاً
            image_msg = {
                "handler": HANDLER_ROOM_MESSAGE,
                "id": gen_random_str(20),
                "room": room,
                "type": MSG_TYPE_IMG,
                "url": image_url,
                "body": f"🎮 {game_type}",
                "length": ""
            }
            await ws.send(json.dumps(image_msg, ensure_ascii=False))
            
            # إرسال النص بعد الصورة
            if text:
                await asyncio.sleep(1)
                await send_group_msg(ws, room, text)
                
    except Exception as e:
        print(f"❌ خطأ في إرسال صورة اللعبة: {str(e)}")



# أضف في الثوابت
HUNTING_GAME = {
    "animals": {
        "rabbit": {"name": "🐰 أرنب", "points": 50, "difficulty": 1, "chance": 30},
        "fox": {"name": "🦊 ثعلب", "points": 100, "difficulty": 2, "chance": 25},
        "deer": {"name": "🦌 غزال", "points": 200, "difficulty": 3, "chance": 20},
        "bear": {"name": "🐻 دب", "points": 500, "difficulty": 4, "chance": 15},
        "lion": {"name": "🦁 أسد", "points": 1000, "difficulty": 5, "chance": 10}
    },
    "hunting_time": 30,
    "cooldown": 300,
    "equipment": {
        "basic": {"name": "قوس بسيط", "accuracy": 50, "cost": 0},
        "advanced": {"name": "بندقية", "accuracy": 75, "cost": 500},
        "pro": {"name": "بندقية صيد محترفة", "accuracy": 90, "cost": 1000}
    }
}

HUNTING_SESSIONS = {}

# أضف قاموس ترجمة الحيوانات
ANIMAL_TRANSLATION = {
    "أرنب": "rabbit",
    "ثعلب": "fox", 
    "غزال": "deer",
    "دب": "bear",
    "أسد": "lion",
    "rabbit": "أرنب",
    "fox": "ثعلب",
    "deer": "غزال", 
    "bear": "دب",
    "lion": "أسد"
}

# عدّل دالة handle_hunting_game
async def handle_hunting_game(ws, data, bot_username, is_silent):
    """لعبة الصيد البرية"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # بدء رحلة صيد
    if msg == "صيد":
        url = "https://up6.cc/2026/01/17691369394081.png"
        # إرسال صورة الصيد أولاً
        await send_group_image(ws, room, url)
        await send_group_msg(ws, room,
            f"""
🌲━━━━━━━━━━━━━━━━━━🌲
   **رحلة صيد برية** 🏹
   
   👤 الصياد: @{frm}
   🎯 المعدات: قوس بسيط
   
   🐾 **الحيوانات المتاحة:**
   • 🐰 أرنب (50 نقطة) - سهلة
   • 🦊 ثعلب (100 نقطة) - متوسطة  
   • 🦌 غزال (200 نقطة) - صعبة
   • 🐻 دب (500 نقطة) - خطيرة
   • 🦁 أسد (1000 نقطة) - نادرة
   
   ⏰ **القواعد:**
   • لديك 30 ثانية للصيد
   • اكتب `اصطد [اسم_الحيوان]`
   • مثال: `اصطد أرنب`
   
   💰 **الجوائز:**
   • الحيوان المطلوب × نقاطه
   • خطأ في الاختيار = خسارة الرصيد
   🌲━━━━━━━━━━━━━━━━━━🌲
            """
        )
        
        # بدء جلسة الصيد
        session_id = f"hunt_{frm}_{room}"
        HUNTING_SESSIONS[session_id] = {
            "hunter": frm,
            "room": room,
            "bot": bot_username,
            "start_time": time.time(),
            "animals_available": list(HUNTING_GAME["animals"].keys()),
            "equipment": "basic"
        }
        
        # إنهاء الجلسة بعد 30 ثانية
        asyncio.create_task(end_hunting_session(session_id))
    
    # محاولة الصيد
    elif msg.startswith("اصطد "):
        session_id = f"hunt_{frm}_{room}"
        
        if session_id not in HUNTING_SESSIONS:
            await send_group_msg(ws, room, "⚠️ ليس لديك جلسة صيد نشطة! اكتب `صيد` للبدء")
            return
        
        try:
            animal_name_ar = msg.split(" ")[1].strip()
            
            # ترجمة الاسم العربي إلى الإنجليزي
            animal_type = None
            for eng, ar in ANIMAL_TRANSLATION.items():
                if ar == animal_name_ar:
                    animal_type = eng
                    break
            
            if not animal_type:
                animal_type = animal_name_ar.lower()
            
            print(f"🎯 محاولة صيد: {animal_name_ar} -> {animal_type}")
            
            if animal_type not in HUNTING_GAME["animals"]:
                await send_group_msg(ws, room, 
                    f"⚠️ اسم حيوان غير صحيح!\n"
                    f"الحيوانات المتاحة:\n"
                    f"• أرنب\n• ثعلب\n• غزال\n• دب\n• أسد"
                )
                return
            
            animal = HUNTING_GAME["animals"][animal_type]
            equipment = HUNTING_SESSIONS[session_id]["equipment"]
            
            # حساب فرصة النجاح
            base_chance = animal["chance"]
            equipment_boost = HUNTING_GAME["equipment"][equipment]["accuracy"]
            success_chance = min(base_chance + (equipment_boost / 10), 95)
            
            # محاكاة الصيد
            await send_group_msg(ws, room, f"🎯 @{frm} يستهدف {ANIMAL_TRANSLATION.get(animal_type, animal_type)}...")
            await asyncio.sleep(2)
            
            is_success = random.randint(1, 100) <= success_chance
            
            if is_success:
                # فوز
                points = animal["points"]
                update_user_points(frm, points, "hunting")
                
                await send_group_msg(ws, room,
                    f"""
🎉━━━━━━━━━━━━━━━━━━🎉
   **اصطياد ناجح!** 🏆
   
   👤 الصياد: @{frm}
   🎯 الهدف: {ANIMAL_TRANSLATION.get(animal_type, animal_type)}
   💰 الجائزة: +{points} نقطة
   🎯 الدقة: {success_chance}%
   
   🏹 موهبة رائعة في الصيد!
🎉━━━━━━━━━━━━━━━━━━🎉
                    """
                )
            else:
                # فشل
                penalty = animal["points"] // 2
                update_user_points(frm, -penalty, "hunting")
                
                escape_messages = [
                    f"هرب بسرعة! 🏃",
                    f"اختبأ في الغابة! 🌳", 
                    f"نجا بصعوبة! 😅",
                    f"كان أسرع من سهمك! 💨"
                ]
                
                await send_group_msg(ws, room,
                    f"""
😢━━━━━━━━━━━━━━━━━━😢
   **فشل في الاصطياد** 💔
   
   👤 الصياد: @{frm}
   🎯 الهدف: {ANIMAL_TRANSLATION.get(animal_type, animal_type)}
   💸 الخسارة: -{penalty} نقطة
   {random.choice(escape_messages)}
   
   💪 حاول مرة أخرى!
😢━━━━━━━━━━━━━━━━━━😢
                    """
                )
            
            # إنهاء الجلسة
            if session_id in HUNTING_SESSIONS:
                del HUNTING_SESSIONS[session_id]
                
        except Exception as e:
            print(f"❌ خطأ في الصيد: {str(e)}")
            await send_group_msg(ws, room, 
                "⚠️ استخدم: `اصطد [اسم_الحيوان]`\n"
                "مثال: اصطد أرنب"
            )
async def end_hunting_session(session_id):
    """إنهاء جلسة الصيد بعد 30 ثانية"""
    await asyncio.sleep(HUNTING_GAME["hunting_time"])
    
    if session_id in HUNTING_SESSIONS:
        session = HUNTING_SESSIONS[session_id]
        ws = get_ws_for_bot(session["bot"])
        
        if ws:
            await send_group_msg(ws, session["room"],
                f"⏰ انتهى وقت الصيد @{session['hunter']}! يمكنك البدء مجدداً بعد 5 دقائق"
            )
        
        del HUNTING_SESSIONS[session_id]



async def handle_direct_message_command(ws, data, bot_username, is_silent):
    """
    معالجة الأمر: s#username#message
    يرسل رسالة خاصة إلى المستخدم المحدد مع معلومات المرسل والغرفة
    """
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من أن البوت ناطق فقط (ليس صامتاً)
    if is_silent:
        return
    
    # التحقق من صيغة الأمر: s#username#message
    if msg.startswith('s#'):
        try:
            # فصل الأجزاء
            parts = msg.split('#')
            if len(parts) >= 3:
                target_username = parts[1].strip()
                message_content = '#'.join(parts[2:]).strip()  # دعم الرسائل التي تحتوي على #
                
                # التحقق من أن الاسم ليس فارغاً
                if not target_username or not message_content:
                    await send_group_msg(ws, room, 
                        f"⚠️ @{frm} صيغة خاطئة!\n"
                        f"استخدم: s#اسم_المستخدم#رسالتك\n"
                        f"مثال: s#ashraf#مرحباً بك"
                    )
                    return
                
                # تنظيف اسم المستخدم
                target_username = target_username.replace('@', '').strip()
                
                # التحقق من صلاحيات المرسل (الماستر فقط)
     #           if not await is_room_master(frm, bot_username, room):
       #             await send_group_msg(ws, room, 
         #               f"⛔ @{frm} ليس لديك صلاحية إرسال رسائل خاصة\n"
         #               f"هذه الميزة للماسترين فقط"
     #               )
       #             return
                
                # بناء الرسالة بشكل منظم
                formatted_message = f"""
📬 **رسالة خاصة** 📬

👤 **من:** @{frm}
🏠 **الغرفة:** {room}
⏰ **التاريخ:** {datetime.now().strftime("%Y-%m-%d %H:%M")}

💬 **الرسالة:**
{message_content}

✨ **تم الإرسال بواسطة بوت:** @{bot_username}
                """
                
                # محاولة إرسال الرسالة
                try:
                    await send_pvt_msg(ws, target_username, formatted_message)
                    
                    # تأكيد الإرسال للمرسل
                    confirmation_msg = f"""
✅ **تم إرسال الرسالة بنجاح**

📤 **إلى:** @{target_username}
👤 **من:** @{frm}
📝 **المحتوى:** {message_content[:50]}{'...' if len(message_content) > 50 else ''}

⏰ {datetime.now().strftime("%H:%M:%S")}
                    """
                    await send_group_msg(ws, room, confirmation_msg)
                    
                    # تسجيل في السجل
          #          await log_direct_message(frm, target_username, message_content, room, bot_username)
                    
                except Exception as send_error:
                    await send_group_msg(ws, room, 
                        f"❌ فشل إرسال الرسالة إلى @{target_username}\n"
                        f"الخطأ: {str(send_error)}"
                    )
                    
        except Exception as e:
            await send_group_msg(ws, room, 
                f"❌ خطأ في معالجة الأمر\n"
                f"التفاصيل: {str(e)}\n\n"
                f"💡 **الصيغة الصحيحة:**\n"
                f"s#اسم_المستخدم#رسالتك"
            )



def search_music_enhanced(search_query, max_results=5):
    """
    بحث محسن عن الموسيقى مع خيارات متعددة
    """
    import re
    
    ydl_opts = {
        'format': 'bestaudio/best',
        'quiet': True,
        'no_warnings': True,
        'default_search': 'ytsearch',
        'noplaylist': True,
        'extract_flat': True,
        'socket_timeout': 15,
        'source_address': '0.0.0.0',
        'force-ipv4': True,
        'cachedir': False,
        'no_color': True,
        'skip_download': True,
        'playlistend': max_results,
        'ignoreerrors': True,
        'no_check_certificate': True,
        'prefer_insecure': True,
        'verbose': False,
    }
    
    try:
        with yt_dlp.YoutubeDL(ydl_opts) as ydl:
            # تنظيف الاستعلام
            cleaned_query = re.sub(r'[^\w\s\u0600-\u06FF\-\.\(\)]', ' ', search_query.strip())
            cleaned_query = ' '.join(cleaned_query.split())
            
            if not cleaned_query:
                print(f"❌ استعلام بحث فارغ: {search_query}")
                return []
            
            print(f"🔍 بحث عن: '{cleaned_query}'")
            
            search_url = f"ytsearch{max_results}:{cleaned_query}"
            info = ydl.extract_info(search_url, download=False)
            
            if not info or 'entries' not in info or not info['entries']:
                print(f"❌ لا توجد نتائج لـ: {cleaned_query}")
                # محاولة بحث بديل
                alt_query = cleaned_query + " music"
                search_url = f"ytsearch{max_results}:{alt_query}"
                info = ydl.extract_info(search_url, download=False)
                
                if not info or 'entries' not in info or not info['entries']:
                    return []
            
            music_list = []
            for entry in info['entries'][:max_results]:
                if not entry:
                    continue
                    
                # استخراج معلومات الموسيقى
                duration = entry.get('duration', 0)
                
                # قبول الأغاني بين 10 ثواني و10 دقائق
                if 10 <= duration <= 600:
                    # الحصول على رابط الفيديو الحقيقي
                    video_id = entry.get('id', '')
                    if video_id:
                        video_url = f"https://www.youtube.com/watch?v={video_id}"
                    else:
                        video_url = entry.get('url', '')
                    
                    music_info = {
                        'url': video_url,  # استخدام رابط الفيديو الكامل
                        'title': entry.get('title', 'No Title'),
                        'duration': duration,
                        'thumbnail': entry.get('thumbnail', ''),
                        'webpage_url': entry.get('webpage_url', ''),
                        'channel': entry.get('channel', 'Unknown'),
                        'view_count': entry.get('view_count', 0),
                        'id': video_id,
                    }
                    music_list.append(music_info)
                    print(f"✅ وجد: {music_info['title'][:50]} - {duration}ثانية")
                else:
                    print(f"⚠️ تخطي: مدة غير مناسبة ({duration}ثانية)")
            
            print(f"📊 تم العثور على {len(music_list)} نتيجة مناسبة")
            return music_list
            
    except Exception as e:
        print(f"🎵 خطأ في البحث: {str(e)}")
        return []



async def handle_roulette_game(ws, data, bot_username, is_silent):
    """لعبة الروليت - اللعبة المطلوبة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "روليت":
        # اختيار رقم عشوائي بين 1 و 6
        number = random.randint(1, 6)
        
        # إرسال النتيجة
        await send_group_msg(ws, room, 
            f"🎲 *الروليت تدور!* 🎲\n"
            f"🎰 الرقم: {number}\n"
            f"👤 اللاعب: @{frm}\n"
            f"🎊 {random.choice(['فوز!', 'مبروك!', 'حظ أوفر!', 'جرب مرة أخرى!'])}"
        )
        return

# 2. لعبة النرد (Dice)
async def handle_dice_game(ws, data, bot_username, is_silent):
    """لعبة النرد"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "نرد":
        # رمي نردين
        dice1 = random.randint(1, 6)
        dice2 = random.randint(1, 6)
        total = dice1 + dice2
        
        await send_group_msg(ws, room,
            f"🎲 *رمي النرد* 🎲\n"
            f"🎰 النرد الأول: {dice1}\n"
            f"🎰 النرد الثاني: {dice2}\n"
            f"📊 المجموع: {total}\n"
            f"👤 اللاعب: @{frm}\n"
            f"🏆 {get_dice_message(total)}"
        )
        return

def get_dice_message(total):
    """رسائل خاصة لكل مجموع نرد"""
    messages = {
        2: "ثنائية النحس! 😱",
        3: "ثلاثي متوسط! 😐",
        7: "الرقم المحظوظ! 🍀",
        11: "أحد عشر ساحر! ✨",
        12: "اثنا عشر الأسطوري! 👑"
    }
    return messages.get(total, "حظاً موفقاً! 🎯")

# 3. لعبة العملة (Coin Flip)
async def handle_coin_game(ws, data, bot_username, is_silent):
    """لعبة رمي العملة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "عملة":
        # رمي العملة
        coin = random.choice(["صورة 👑", "كتابة 💰"])
        
        await send_group_msg(ws, room,
            f"🪙 *رمي العملة* 🪙\n"
            f"🎰 النتيجة: {coin}\n"
            f"👤 اللاعب: @{frm}\n"
            f"💫 {random.choice(['ربحت الرهان!', 'فوز!', 'محظوظ اليوم!'])}"
        )
        return

# 4. لعبة الألوان (Colors)
async def handle_colors_game(ws, data, bot_username, is_silent):
    """لعبة تخمين اللون"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "الوان":
        colors = ["🔴 أحمر", "🟢 أخضر", "🔵 أزرق", "🟡 أصفر", "🟣 بنفسجي", "⚫ أسود"]
        selected_color = random.choice(colors)
        
        await send_group_msg(ws, room,
            f"🌈 *لعبة الألوان* 🌈\n"
            f"🎨 اللون: {selected_color}\n"
            f"👤 اللاعب: @{frm}\n"
            f"🎨 {random.choice(['لون جميل!', 'اختيار رائع!', 'جرب لون آخر!'])}"
        )
        return

# 5. لعبة الكروت (Cards)
async def handle_cards_game(ws, data, bot_username, is_silent):
    """لعبة سحب الكروت"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "كروت":
        cards = [
            "🂡 آس البستوني", "🂱 آس القلوب", "🃁 آس الدوماتي", "🃉 آس الكلوب",
            "🂮 ملك البستوني", "🂾 ملك القلوب", "🃎 ملك الدوماتي", "🃞 ملك الكلوب",
            "🂭 ملكة البستوني", "🂽 ملكة القلوب", "🃍 ملكة الدوماتي", "🃝 ملكة الكلوب"
        ]
        selected_card = random.choice(cards)
        
        await send_group_msg(ws, room,
            f"🃏 *لعبة الكروت* 🃏\n"
            f"🎴 الكارت: {selected_card}\n"
            f"👤 اللاعب: @{frm}\n"
            f"🎭 {get_card_message(selected_card)}"
        )
        return

def get_card_message(card):
    """رسائل خاصة للكروت"""
    if "آس" in card:
        return "الكارت الأقوى! 🏆"
    elif "ملك" in card:
        return "القائد! 👑"
    elif "ملكة" in card:
        return "السيدة الأولى! 👸"
    else:
        return "حظاً موفقاً! 🎯"


async def only_kick(ws, room, tr):
    jsonbody = {HANDLER: HANDLER_ROOM_ADMIN, ID: gen_random_str(20), TYPE: TARGET_ROLE_KICK, ROOM: room, USERR: tr, TTT: "none" }
    #print(jsonbody)
    await ws.send(json.dumps(jsonbody))


def load_protection_settings():
    """تحميل إعدادات الحماية"""
    global PROTECTION_SETTINGS
    try:
        if os.path.exists(PROTECTION_SETTINGS_FILE):
            with open(PROTECTION_SETTINGS_FILE, 'r', encoding='utf-8') as f:
                PROTECTION_SETTINGS = json.load(f)
            print(f"✅ تم تحميل إعدادات الحماية لـ {len(PROTECTION_SETTINGS)} غرفة")
    except Exception as e:
        print(f"❌ خطأ في تحميل إعدادات الحماية: {e}")
        PROTECTION_SETTINGS = {}

def save_protection_settings():
    """حفظ إعدادات الحماية"""
    try:
        with open(PROTECTION_SETTINGS_FILE, 'w', encoding='utf-8') as f:
            json.dump(PROTECTION_SETTINGS, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ إعدادات الحماية")
    except Exception as e:
        print(f"❌ خطأ في حفظ إعدادات الحماية: {e}")


async def check_and_protect_user(ws, data, bot_username):
    """التحقق من المستخدم وحظره إذا كان مخالفاً لشروط الحماية"""
    try:
        # استخراج البيانات
        room = data.get('name', '')
        username = data.get('username', '')
        
        # تجاهل إذا كان البوت نفسه
        if username == bot_username:
            return
        
        # التحقق من إعدادات الحماية للغرفة
        if room not in PROTECTION_SETTINGS:
            return
        
        settings = PROTECTION_SETTINGS[room]
        if not settings.get('enabled', False):
            return
        
        # الحصول على معلومات البوت والغرفة للتحقق من الماستر
        bot_info = SUB_BOTS.get(bot_username, {})
        room_info = bot_info.get('rooms', {}).get(room, {})
        master_user = room_info.get('master')
        
        if not master_user:
            return
        
        # جلب معلومات المستخدم (سنقوم بتحسينها لاحقاً)
        # حالياً سنستخدم طريقة مبسطة: إذا كان المستخدم ليس له صورة أو تاريخ جديد
        # يمكنك تحسين هذه الدالة لاحقاً بجلب معلومات البروفايل
        
        # إرسال طلب بروفايل للمستخدم للتحقق من تاريخه وصورته
        await fetch_user_profile(ws, username, room)
        
        # سنقوم بالتخزين المؤقت للبيانات ومعالجتها في دالة handle_profile_response
        # مع إضافة التحقق من الحماية
        
    except Exception as e:
        print(f"❌ خطأ في check_and_protect_user: {e}")



async def handle_protection_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر نظام الحماية"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر
    if not await is_room_master(frm, bot_username, room):
        return
    
    # أمر تفعيل الحماية bn@on
    if msg == "bn@on":
        # تفعيل الحماية مع الإعدادات الافتراضية (حظر الحسابات الأقل من 30 يوم والتي بدون صورة)
        PROTECTION_SETTINGS[room] = {
            'enabled': True,
            'min_days': 30,
            'block_no_photo': True,
            'activated_by': frm,
            'activated_at': datetime.now().isoformat()
        }
        save_protection_settings()
        
        await send_group_msg(ws, room, f"""
🛡️━━━━━━━━━━━━━━━━━━━━🛡️
   *تم تفعيل نظام الحماية* ✅
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   
   📋 الإعدادات التلقائية:
   ├─ ⏳ عمر الحساب: 30+ يوم
   ├─ 📸 صورة شخصية: مطلوبة
   └─ 🚫 سيتم حظر المخالفين
   
   ⚔️ الغرفة الآن تحت الحماية!
━━━━━━━━━━━━━━━━━━━━
🛡️ لأوامر إضافية:
bn@off - إيقاف الحماية
bn@settings - عرض الإعدادات
bn@days@رقم - تعديل الأيام
bn@photo@on/off - تفعيل/تعطيل شرط الصورة
        """)
        return
    
    # أمر إيقاف الحماية
    elif msg == "bn@off":
        if room in PROTECTION_SETTINGS:
            PROTECTION_SETTINGS[room]['enabled'] = False
            save_protection_settings()
            
            await send_group_msg(ws, room, f"""
🛡️━━━━━━━━━━━━━━━━━━━━🛡️
   *تم إيقاف نظام الحماية* ⏸️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   📋 عادت الغرفة للوضع الطبيعي
━━━━━━━━━━━━━━━━━━━━
            """)
        else:
            await send_group_msg(ws, room, "⚠️ نظام الحماية غير مفعل في هذه الغرفة")
        return
    
    # أمر عرض الإعدادات
    elif msg == "bn@settings":
        if room in PROTECTION_SETTINGS:
            settings = PROTECTION_SETTINGS[room]
            status = "🟢 مفعل" if settings.get('enabled') else "🔴 معطل"
            
            await send_group_msg(ws, room, f"""
📋━━━━━━━━━━━━━━━━━━━━📋
   *إعدادات الحماية الحالية*
━━━━━━━━━━━━━━━━━━━━
   📊 الحالة: {status}
   ⏳ الحد الأدنى للأيام: {settings.get('min_days', 0)} يوم
   📸 شرط الصورة: {'مفعل ✅' if settings.get('block_no_photo') else 'معطل ❌'}
   👤 آخر تعديل: @{settings.get('activated_by', 'غير معروف')}
   ⏰ الوقت: {settings.get('activated_at', 'غير معروف')}
━━━━━━━━━━━━━━━━━━━━
📝 للتعديل:
bn@days@رقم - تغيير الأيام
bn@photo@on/off - تغيير شرط الصورة
            """)
        else:
            await send_group_msg(ws, room, "📋 لا توجد إعدادات حماية لهذه الغرفة")
        return
    
    # أمر تعديل عدد الأيام
    elif msg.startswith("bn@days@"):
        try:
            days = int(msg.split("@")[2].strip())
            if days < 0:
                await send_group_msg(ws, room, "⚠️ عدد الأيام يجب أن يكون 0 أو أكثر")
                return
            
            if room not in PROTECTION_SETTINGS:
                PROTECTION_SETTINGS[room] = {'enabled': False}
            
            PROTECTION_SETTINGS[room]['min_days'] = days
            PROTECTION_SETTINGS[room]['activated_by'] = frm
            PROTECTION_SETTINGS[room]['activated_at'] = datetime.now().isoformat()
            save_protection_settings()
            
            await send_group_msg(ws, room, f"""
✅ تم تحديث الحد الأدنى للأيام إلى {days} يوم
📝 استخدم bn@settings لعرض الإعدادات الحالية
            """)
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: bn@days@30 (حيث 30 هو عدد الأيام)")
        return
    
    # أمر تفعيل/تعطيل شرط الصورة
    elif msg.startswith("bn@photo@"):
        try:
            option = msg.split("@")[2].strip().lower()
            
            if option not in ['on', 'off']:
                await send_group_msg(ws, room, "⚠️ استخدم: bn@photo@on أو bn@photo@off")
                return
            
            if room not in PROTECTION_SETTINGS:
                PROTECTION_SETTINGS[room] = {'enabled': False}
            
            PROTECTION_SETTINGS[room]['block_no_photo'] = (option == 'on')
            PROTECTION_SETTINGS[room]['activated_by'] = frm
            PROTECTION_SETTINGS[room]['activated_at'] = datetime.now().isoformat()
            save_protection_settings()
            
            status = "مفعل ✅" if option == 'on' else "معطل ❌"
            await send_group_msg(ws, room, f"""
✅ تم {status} شرط وجود صورة شخصية
📝 استخدم bn@settings لعرض الإعدادات الحالية
            """)
        except:
            await send_group_msg(ws, room, "⚠️ استخدم: bn@photo@on أو bn@photo@off")
        return
    
    # أمر عرض سجل الحماية
    elif msg == "bn@log":
        try:
            if not os.path.exists(PROTECTION_LOG_FILE):
                await send_group_msg(ws, room, "📋 لا يوجد سجل حماية بعد")
                return
            
            with open(PROTECTION_LOG_FILE, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
            
            # تصفية سجل الغرفة الحالية
            room_log = [entry for entry in log_data if entry.get('room') == room]
            
            if not room_log:
                await send_group_msg(ws, room, f"📋 لا يوجد سجل حماية للغرفة {room}")
                return
            
            # عرض آخر 10 إجراءات
            recent_log = room_log[-10:]
            log_text = "\n".join([
                f"• @{entry['username']} - {entry['reason']} ({entry['timestamp'][:10]})"
                for entry in recent_log
            ])
            
            await send_group_msg(ws, room, f"""
📋━━━━━━━━━━━━━━━━━━━━📋
   *سجل الحماية (آخر 10)*
━━━━━━━━━━━━━━━━━━━━
{log_text}
━━━━━━━━━━━━━━━━━━━━
📊 إجمالي المحظورين: {len(room_log)}
            """)
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في عرض السجل: {e}")



def load_game_control():
    """تحميل إعدادات التحكم في الألعاب"""
    global GAME_CONTROL
    try:
        if os.path.exists(GAME_CONTROL_FILE):
            with open(GAME_CONTROL_FILE, 'r', encoding='utf-8') as f:
                GAME_CONTROL = json.load(f)
            print(f"✅ تم تحميل إعدادات التحكم في الألعاب لـ {len(GAME_CONTROL)} بوت")
    except Exception as e:
        print(f"❌ خطأ في تحميل إعدادات التحكم في الألعاب: {e}")
        GAME_CONTROL = {}

def save_game_control():
    """حفظ إعدادات التحكم في الألعاب"""
    try:
        with open(GAME_CONTROL_FILE, 'w', encoding='utf-8') as f:
            json.dump(GAME_CONTROL, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ إعدادات التحكم في الألعاب")
    except Exception as e:
        print(f"❌ خطأ في حفظ إعدادات التحكم في الألعاب: {e}")

def is_game_enabled(bot_username, room, game_type="games"):
    """التحقق إذا كانت اللعبة مفعلة لبوت معين في غرفة محددة"""
    try:
        # طباعة للتشخيص
        print(f"🔍 التحقق من تفعيل {game_type} للبوت {bot_username} في غرفة {room}")
        
        if bot_username in GAME_CONTROL and room in GAME_CONTROL[bot_username]:
            settings = GAME_CONTROL[bot_username][room]
            is_enabled = settings.get(game_type, True)
            print(f"   النتيجة: {'مفعل' if is_enabled else 'معطل'} (من الإعدادات)")
            return is_enabled
        
        print(f"   النتيجة: مفعل (افتراضي)")
        return True  # افتراضياً الألعاب مفعلة
    except Exception as e:
        print(f"❌ خطأ في التحقق من تفعيل اللعبة: {e}")
        return True


async def handle_game_control_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر التحكم في الألعاب"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر
    if not await is_room_master(frm, bot_username, room):
        return
    
    # أمر إيقاف جميع الألعاب
    if msg == "game@off":
        if bot_username not in GAME_CONTROL:
            GAME_CONTROL[bot_username] = {}
        
        GAME_CONTROL[bot_username][room] = {
            "games": False,  # جميع الألعاب
            "dragon": False,  # التنين
            "treasure": False,  # الكنز
            "disabled_by": frm,
            "disabled_at": datetime.now().isoformat()
        }
        save_game_control()
        
        await send_group_msg(ws, room, f"""
🎮━━━━━━━━━━━━━━━━━━━━🎮
   *تم إيقاف جميع الألعاب* ⏸️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   🤖 البوت: @{bot_username}
   🏠 الغرفة: {room}
   
   📋 الألعاب المتوقفة:
   ├─ 🎲 الألعاب التفاعلية
   ├─ 🐉 التنين الأسطوري
   └─ 💰 نظام الكنوز
   
   ⏰ ستعود في وقتها المحدد
   عند تشغيلها مرة أخرى
━━━━━━━━━━━━━━━━━━━━
🔛 لإعادة التشغيل: game@on
📋 لعرض الحالة: game@status
        """)
        return
    
    # أمر تشغيل جميع الألعاب
    elif msg == "game@on":
        if bot_username in GAME_CONTROL and room in GAME_CONTROL[bot_username]:
            # حذف الإعدادات (العودة للافتراضي)
            del GAME_CONTROL[bot_username][room]
            if not GAME_CONTROL[bot_username]:
                del GAME_CONTROL[bot_username]
            save_game_control()
        
        await send_group_msg(ws, room, f"""
🎮━����━━━━━━━━━━━━━━━━━━🎮
   *تم تشغيل جميع الألعاب* ▶️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   🤖 البوت: @{bot_username}
   🏠 الغرفة: {room}
   
   ✅ الألعاب ستعود للظهور
   في أوقاتها المحددة
━━━━━━━━━━━━━━━━━━━━
        """)
        return
    
    # أمر إيقاف الألعاب التفاعلية فقط
    elif msg == "game@games@off":
        if bot_username not in GAME_CONTROL:
            GAME_CONTROL[bot_username] = {}
        if room not in GAME_CONTROL[bot_username]:
            GAME_CONTROL[bot_username][room] = {"games": True, "dragon": True, "treasure": True}
        
        GAME_CONTROL[bot_username][room]["games"] = False
        GAME_CONTROL[bot_username][room]["disabled_by"] = frm
        GAME_CONTROL[bot_username][room]["disabled_at"] = datetime.now().isoformat()
        save_game_control()
        
        await send_group_msg(ws, room, f"""
🎮━━━━━━━━━━━━━━━━━━━━🎮
   *تم إيقاف الألعاب التفاعلية* ⏸️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   
   📋 الألعاب المتوقفة:
   ├─ 🎲 سباق
   ├─ 🔤 لعبة الكلمات
   ├� 🎯 مسابقة الرياضيات
   └─ 🍽️ لعبة المطعم
   
   ✅ التنين والكنز مستمران
━━━━━━━━━━━━━━━━━━━━
        """)
        return
    
    # أمر إيقاف التنين فقط
    elif msg == "game@dragon@off":
        if bot_username not in GAME_CONTROL:
            GAME_CONTROL[bot_username] = {}
        if room not in GAME_CONTROL[bot_username]:
            GAME_CONTROL[bot_username][room] = {"games": True, "dragon": True, "treasure": True}
        
        GAME_CONTROL[bot_username][room]["dragon"] = False
        GAME_CONTROL[bot_username][room]["disabled_by"] = frm
        GAME_CONTROL[bot_username][room]["disabled_at"] = datetime.now().isoformat()
        save_game_control()
        
        await send_group_msg(ws, room, f"""
🐉━━━━━━━━━━━━━━━━━━━━🐉
   *تم إيقاف ظهور التنين* ⏸️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   
   📋 لن يظهر التنين في هذه الغرفة
   ✅ الألعاب الأخرى مستمرة
━━━━━━━━━━━━━━━━━━━━
🔛 للتشغيل: game@dragon@on
        """)
        return
    
    # أمر إيقاف الكنز فقط
    elif msg == "game@treasure@off":
        if bot_username not in GAME_CONTROL:
            GAME_CONTROL[bot_username] = {}
        if room not in GAME_CONTROL[bot_username]:
            GAME_CONTROL[bot_username][room] = {"games": True, "dragon": True, "treasure": True}
        
        GAME_CONTROL[bot_username][room]["treasure"] = False
        GAME_CONTROL[bot_username][room]["disabled_by"] = frm
        GAME_CONTROL[bot_username][room]["disabled_at"] = datetime.now().isoformat()
        save_game_control()
        
        await send_group_msg(ws, room, f"""
💰━━━━━━━━━━━━━━━━━━━━💰
   *تم إيقاف نظام الكنوز* ⏸️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   
   📋 لن تظهر الكنوز في هذه الغرفة
   ✅ الألعاب الأخرى مستمرة
━━━━━━━━━━━━━━━━━━━━
🔛 للتشغيل: game@treasure@on
        """)
        return
    
    # أمر تشغيل عنصر معين
    elif msg.startswith("game@") and msg.endswith("@on"):
        parts = msg.split("@")
        if len(parts) == 3:
            game_type = parts[1]  # games, dragon, treasure
            
            if bot_username not in GAME_CONTROL:
                GAME_CONTROL[bot_username] = {}
            if room not in GAME_CONTROL[bot_username]:
                GAME_CONTROL[bot_username][room] = {"games": True, "dragon": True, "treasure": True}
            
            GAME_CONTROL[bot_username][room][game_type] = True
            save_game_control()
            
            game_names = {
                "games": "الألعاب التفاعلية",
                "dragon": "التنين الأسطوري",
                "treasure": "نظام الكنوز"
            }
            
            await send_group_msg(ws, room, f"""
✅━━━━━━━━━━━━━━━━━━━━✅
   *تم تشغيل {game_names.get(game_type, game_type)}* ▶️
━━━━━━━━━━━━━━━━━━━━
   👤 بواسطة: @{frm}
   🏠 الغرفة: {room}
   
   🔔 ستعود للظهور في وقتها
━━━━━━━━━━━━━━━━━━━━
        """)
        return
    
    # أمر عرض حالة الألعاب
    elif msg == "game@status":
        status_msg = f"""
📊━━━━━━━━━━━━━━━━━━━━📊
   *حالة الألعاب في الغرفة*
━━━━━━━━━━━━━━━━━━━━
   🤖 البوت: @{bot_username}
   🏠 الغرفة: {room}
   
   """
        
        if bot_username in GAME_CONTROL and room in GAME_CONTROL[bot_username]:
            settings = GAME_CONTROL[bot_username][room]
            
            games_status = "🟢 مفعلة" if settings.get("games", True) else "🔴 معطلة"
            dragon_status = "🟢 مفعل" if settings.get("dragon", True) else "🔴 معطل"
            treasure_status = "🟢 مفعل" if settings.get("treasure", True) else "🔴 معطل"
            
            status_msg += f"""
   🎲 الألعاب التفاعلية: {games_status}
   🐉 التنين الأسطوري: {dragon_status}
   💰 نظام الكنوز: {treasure_status}
   
   👤 آخر تعديل: @{settings.get('disabled_by', 'غير معروف')}
   ⏰ الوقت: {settings.get('disabled_at', 'غير معروف')}
            """
        else:
            status_msg += """
   🎲 الألعاب التفاعلية: 🟢 مفعلة
   🐉 التنين الأسطوري: 🟢 مفعل
   💰 نظام الكنوز: 🟢 مفعل
   
   ✅ جميع الألعاب تعمل بشكل طبيعي
            """
        
        status_msg += "\n━━━━━━━━━━━━━━━━━━━━"
        await send_group_msg(ws, room, status_msg)
        return


def load_difference_games():
    """تحميل بيانات لعبة اختلاف"""
    global DIFFERENCE_GAMES
    try:
        if os.path.exists(DIFFERENCE_GAME_FILE):
            with open(DIFFERENCE_GAME_FILE, 'r', encoding='utf-8') as f:
                DIFFERENCE_GAMES = json.load(f)
            print(f"✅ تم تحميل {len(DIFFERENCE_GAMES)} لعبة اختلاف")
    except Exception as e:
        print(f"❌ خطأ في تحميل ألعاب اختلاف: {e}")
        DIFFERENCE_GAMES = {}

def save_difference_games():
    """حفظ بيانات لعبة اختلاف"""
    try:
        with open(DIFFERENCE_GAME_FILE, 'w', encoding='utf-8') as f:
            # تحويل البيانات إلى صيغة قابلة للحفظ
            save_data = {}
            for room, game in DIFFERENCE_GAMES.items():
                save_data[room] = {
                    "emojis": game["emojis"],
                    "correct_line": game["correct_line"],
                    "player": game["player"],
                    "start_time": game["start_time"],
                    "attempts": game.get("attempts", 0)
                }
            json.dump(save_data, f, ensure_ascii=False, indent=2)
        print("✅ تم حفظ ألعاب اختلاف")
    except Exception as e:
        print(f"❌ خطأ في حفظ ألعاب اختلاف: {e}")


def create_difference_game():
    """إنشاء لعبة اختلاف جديدة"""
    # اختيار مجموعة إيموجيات عشوائية
    emoji_set = random.choice(DIFFERENCE_EMOJIS)
    
    # اختيار إيموجي مختلف
    different_emoji = random.choice(emoji_set)
    
    # التأكد أن الإيموجي المختلف ليس نفس الإيموجي الأساسي
    base_emoji = emoji_set[0]
    while different_emoji == base_emoji and len(emoji_set) > 1:
        different_emoji = random.choice(emoji_set)
    
    # تحديد السطر الذي سيحتوي على الاختلاف (0-3)
    correct_line = random.randint(0, 3)
    
    # بناء الأسطر الأربعة
    lines = []
    for i in range(4):
        if i == correct_line:
            # السطر الذي يحتوي على الاختلاف
            line = [different_emoji] * 5
        else:
            # الأسطر العادية
            line = [base_emoji] * 5
        lines.append(line)
    
    return {
        "emojis": lines,
        "correct_line": correct_line + 1,  # +1 للعرض (1-4 بدلاً من 0-3)
        "base_emoji": base_emoji,
        "different_emoji": different_emoji
    }


async def handle_difference_game(ws, data, bot_username, is_silent):
    """معالجة لعبة اختلاف"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من تفعيل الألعاب
    if not is_game_enabled(bot_username, room, "games"):
        await send_group_msg(ws, room, f"⏸️ @{frm} الألعاب التفاعلية معطلة حالياً في هذه الغرفة")
        return
    
    # أمر بدء اللعبة
    if msg == "اختلاف":
        # التحقق من عدم وجود لعبة نشطة
        if room in DIFFERENCE_GAMES:
            # التحقق من انتهاء الوقت (دقيقتان)
            if time.time() - DIFFERENCE_GAMES[room]["start_time"] > 120:
                # اللعبة القديمة انتهت، نبدأ جديدة
                del DIFFERENCE_GAMES[room]
            else:
                await send_group_msg(ws, room, f"⚠️ @{frm} توجد لعبة اختلاف نشطة حالياً! اكتب رقم السطر (1-4) للتخمين")
                return
        
        # إنشاء لعبة جديدة
        game_data = create_difference_game()
        
        # حفظ اللعبة
        DIFFERENCE_GAMES[room] = {
            "emojis": game_data["emojis"],
            "correct_line": game_data["correct_line"],
            "base_emoji": game_data["base_emoji"],
            "different_emoji": game_data["different_emoji"],
            "player": frm,
            "start_time": time.time(),
            "attempts": 0,
            "hints_used": 0
        }
        
        save_difference_games()
        
        # بناء رسالة اللعبة
        game_msg = f"""
   *لعبة اختلاف* 🔍
👤 اللاعب: @{frm}
⏰ الوقت: دقيقتان

🔍 **ابحث عن الاختلاف:**
"""
        
        # عرض الأسطر
        for i, line in enumerate(game_data["emojis"], 1):
            line_text = " ".join(line)
            game_msg += f"\n• {i}: {line_text}"
        
        game_msg += f"""
📝 **اكتب رقم السطر (1-4)**
💡 الذي تعتقد أن فيه الاختلاف
        """
        
        await send_group_msg(ws, room, game_msg)
        
        # بدء مؤقت لانتهاء اللعبة
        asyncio.create_task(end_difference_game(ws, room, bot_username))
        return
    
    # معالجة تخمين اللاعب
    elif room in DIFFERENCE_GAMES and msg.isdigit() and 1 <= int(msg) <= 4:
        game = DIFFERENCE_GAMES[room]
        
        # التحقق من أن اللاعب هو نفسه
        if game["player"] != frm:
            return
        
        # زيادة عدد المحاولات
        game["attempts"] = game.get("attempts", 0) + 1
        guess = int(msg)
        
        if guess == game["correct_line"]:
            # إجابة صحيحة
            points = 50 - (game.get("attempts", 1) - 1) * 5  # كل محاولة خاطئة تنقص 5 نقاط
            if points < 10:
                points = 10
            
            # تحديث نقاط المستخدم
            new_points = update_user_points(frm, points, "difference_game")
            
            # رسالة الفوز
            win_msg = f"""
   *مبروك! إجابة صحيحة* ✅
👤 @{frm}
🔍 الاختلاف كان في السطر {game["correct_line"]}

💰 **المكافأة:**
├─ +{points} نقطة 🎯
└─ الرصيد الجديد: {new_points} نقطة

📊 المحاولات: {game.get("attempts", 1)}
🎮 اكتب **اختلاف** للعب مجدداً
"""
            
            await send_group_msg(ws, room, win_msg)
            
            # حذف اللعبة
            del DIFFERENCE_GAMES[room]
            save_difference_games()
            
        else:
            # إجابة خاطئة
            hint = ""
            if game.get("attempts", 0) >= 2 and game.get("hints_used", 0) < 1:
                # إعطاء تلميح بعد محاولتين خاطئتين
                game["hints_used"] = 1
                if game["correct_line"] <= 2:
                    hint = "\n💡 **تلميح:** الاختلاف في النصف الأول (سطر 1 أو 2)"
                else:
                    hint = "\n💡 **تلميح:** الاختلاف في النصف الثاني (سطر 3 أو 4)"
            
            wrong_msg = f"""
❌━━━━━━━━━━━━━━━━━━━━❌
   *إجابة خاطئة* ❗
━━━━━━━━━━━━━━━━━━━━
👤 @{frm}
📝 اخترت السطر {guess}
🔍 الاختلاف ليس هنا!

📊 المحاولة: {game.get("attempts", 1)}/5
{hint}
━━━━━━━━━━━━━━━━━━━━
💡 جرب مرة أخرى (1-4)
❌━━━━━━━━━━━━━━━━━━━━❌
            """
            
            await send_group_msg(ws, room, wrong_msg)
            
            # إذا وصل لـ 5 محاولات خاطئة، تنتهي اللعبة
            if game.get("attempts", 0) >= 5:
                end_msg = f"""
⏰━━━━━━━━━━━━━━━━━━━━⏰
   *انتهت اللعبة* 🏁
━━━━━━━━━━━━━━━━━━━━
👤 @{frm}
🔍 الاختلاف كان في السطر {game["correct_line"]}

💡 يمكنك المحاولة مجدداً
🎮 اكتب **اختلاف** للعب مرة أخرى
━━━━━━━━━━━━━━━━━━━━
            """
                await send_group_msg(ws, room, end_msg)
                del DIFFERENCE_GAMES[room]
                save_difference_games()
            
            save_difference_games()

async def end_difference_game(ws, room, bot_username):
    """إنهاء لعبة اختلاف بعد انتهاء الوقت"""
    await asyncio.sleep(120)  # دقيقتان
    
    if room in DIFFERENCE_GAMES:
        game = DIFFERENCE_GAMES[room]
        
        end_msg = f"""
⏰━━━━━━━━━━━━━━━━━━━━⏰
   *انتهى الوقت* ⌛
━━━━━━━━━━━━━━━━━━━━
👤 @{game['player']}
🔍 الاختلاف كان في السطر {game['correct_line']}

💡 لم يتمكن أحد من الحل
🎮 اكتب **اختلاف** للعب مجدداً
━━━━━━━━━━━━━━━━━━━━
        """
        
        await send_group_msg(ws, room, end_msg)
        del DIFFERENCE_GAMES[room]
        save_difference_games()



async def show_difference_help(ws, room):
    """عرض تعليمات لعبة اختلاف"""
    help_msg = f"""
   *لعبة اختلاف - شرح* 📖
🎮 **كيف تلعب:**
1️⃣ اكتب **اختلاف** لبدء اللعبة
2️⃣ ستظهر 4 أسطر من الإيموجيات
3️⃣ سطر واحد فقط يحتوي على إيموجي مختلف
4️⃣ اكتب رقم السطر (1-4) الذي تعتقد أن فيه الاختلاف

💰 **نظام النقاط:**
├─ المحاولة الأولى: 50 نقطة
├─ المحاولة الثانية: 45 نقطة
├─ المحاولة الثالثة: 40 نقطة
├─ المحاولة الرابعة: 35 نقطة
└─ المحاولة الخامسة: 30 نقطة

⏰ **معلومات إضافية:**
├─ مدة اللعبة: دقيقتان
├─ أقصى عدد محاولات: 5
└─ تلميح بعد محاولتين خاطئتين
"""
    await send_group_msg(ws, room, help_msg)



async def cleanup_old_difference_games():
    """تنظيف ألعاب اختلاف المنتهية"""
    while True:
        await asyncio.sleep(300)  # كل 5 دقائق
        
        current_time = time.time()
        rooms_to_remove = []
        
        for room, game in DIFFERENCE_GAMES.items():
            if current_time - game["start_time"] > 300:  # 5 دقائق
                rooms_to_remove.append(room)
        
        for room in rooms_to_remove:
            del DIFFERENCE_GAMES[room]
        
        if rooms_to_remove:
            save_difference_games()
            print(f"🧹 تم تنظيف {len(rooms_to_remove)} لعبة اختلاف منتهية")



async def force_end_difference_game(ws, data, bot_username, is_silent):
    """إنهاء لعبة اختلاف بالقوة (للماستر فقط)"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    if msg == "اختلاف انهاء" and await is_room_master(frm, bot_username, room):
        if room in DIFFERENCE_GAMES:
            game = DIFFERENCE_GAMES[room]
            
            end_msg = f"""
🛑━━━━━━━━━━━━━━━━━━━━🛑
   *تم إنهاء اللعبة* ⏹️
━━━━━━━━━━━━━━━━━━━━
👤 بواسطة: @{frm}
🔍 الاختلاف كان في السطر {game['correct_line']}

💡 يمكن بدء لعبة جديدة الآن
━━━━━━━━━━━━━━━━━━━━
            """
            
            await send_group_msg(ws, room, end_msg)
            del DIFFERENCE_GAMES[room]
            save_difference_games()
        else:
            await send_group_msg(ws, room, "⚠️ لا توجد لعبة اختلاف نشطة")


async def handle_sub_bot_private_message(ws, data, bot_username, is_silent):
    """معالجة الرسائل الخاصة للبوتات الفرعية"""
    try:
        msg = data.get(MSG_BODY, '').strip()
        frm = data.get(MSG_FROM, '')
        
        if not msg or not frm:
            return
        
        # تجاهل رسائل البوت نفسه
        if frm == bot_username:
            return
        
        print(f"📩 [{bot_username}] رسالة خاصة من @{frm}: {msg[:50]}...")
        
        # التحقق من أن المرسل هو ماستر في أي غرفة من غرف البوت
        bot_info = SUB_BOTS.get(bot_username, {})
        bot_rooms = list(bot_info.get('rooms', {}).keys())
        
        if not bot_rooms:
            return
        
        # التحقق من صلاحية المستخدم
        is_master = False
        master_rooms = []
        
        for room in bot_rooms:
            if await is_room_master(frm, bot_username, room):
                is_master = True
                master_rooms.append(room)
        
        if not is_master:
            # إذا لم يكن ماستر، يمكنه استخدام أوامر عامة فقط
            await handle_public_private_commands(ws, data, bot_username, is_silent, frm)
            return
        
        # **معالجة أوامر الإدارة في الخاص**
        
        # أمر حظر
        if msg.startswith("b@"):
            target = msg.split("@")[1].strip()
            if target:
                # تنفيذ الحظر في جميع غرف الماستر
                for room in master_rooms:
                    await only_baned(ws, room, target, bot_username)
                await send_pvt_msg(ws, frm, f"✅ تم حظر @{target} في {len(master_rooms)} غرفة")
        
        # أمر طرد
        elif msg.startswith("k@"):
            target = msg.split("@")[1].strip()
            if target:
                for room in master_rooms:
                    await only_kick(ws, room, target)
                await send_pvt_msg(ws, frm, f"✅ تم طرد @{target} ")
        
        # أمر ترقية لعضو
        elif msg.startswith("m@"):
            target = msg.split("@")[1].strip()
            if target:
                for room in master_rooms:
                    await only_member(ws, room, target)
                await send_pvt_msg(ws, frm, f"✅ تم ترقية @{target} إلى عضو في {len(master_rooms)} غرفة")
        
        # أمر ترقية لأونر
        elif msg.startswith("o@"):
            target = msg.split("@")[1].strip()
            if target:
                for room in master_rooms:
                    await only_owner(ws, room, target)
                await send_pvt_msg(ws, frm, f"✅ تم ترقية @{target} إلى أونر في {len(master_rooms)} غرفة")
        
        # أمر ترقية لأدمن
        elif msg.startswith("a@"):
            target = msg.split("@")[1].strip()
            if target:
                for room in master_rooms:
                    await only_admin(ws, room, target)
                await send_pvt_msg(ws, frm, f"✅ تم ترقية @{target} إلى أدمن في {len(master_rooms)} غرفة")
        
        # أمر إزالة صلاحيات
        elif msg.startswith("n@"):
            target = msg.split("@")[1].strip()
            if target:
                for room in master_rooms:
                    await only_none(ws, room, target)
                await send_pvt_msg(ws, frm, f"✅ تم إزالة صلاحيات @{target} في {len(master_rooms)} غرفة")



        elif msg == "مساعدة" or msg == "help":
            await show_master_private_help(ws, frm, bot_username, master_rooms)

        # أوامر إضافية للماستر
        elif msg == "غرفي":
            rooms_list = "\n".join([f"• {room}" for room in master_rooms])
            await send_pvt_msg(ws, frm, f"📋 غرفك التي تديرها:\n{rooms_list}")
        
        elif msg == "حالة البوت":
            await send_pvt_msg(ws, frm, f"""
📊 حالة البوت {bot_username}
━━━━━━━━━━━━━━━━━━
🟢 الحالة: متصل
🏠 عدد الغرف: {len(bot_rooms)}
👥 غرفك: {len(master_rooms)}
⏰ آخر نشاط: {datetime.now().strftime('%H:%M:%S')}
            """)
        
        elif msg.startswith("قول "):
            # إرسال رسالة في الغرفة
            text = msg[4:].strip()
            if text and master_rooms:
                await send_group_msg(ws, master_rooms[0], f" {text}")
                await send_pvt_msg(ws, frm, f"✅ تم الإرسال في {master_rooms[0]}")
        
        else:
            await send_pvt_msg(ws, frm, "⚠️ أمر غير معروف. أرسل 'مساعدة' لعرض الأوامر")
            
    except Exception as e:
        print(f"❌ [{bot_username}] خطأ في معالجة الرسالة الخاصة: {e}")
        try:
            await send_pvt_msg(ws, frm, f"❌ حدث خطأ: {str(e)[:50]}")
        except:
            pass



async def handle_public_private_commands(ws, data, bot_username, is_silent, frm):
    """معالجة الأوامر العامة في الخاص (لغير الماستر)"""
    msg = data.get(MSG_BODY, '').strip()
    
    # أوامر عامة يمكن للجميع استخدامها
    if msg == "مساعدة" or msg == "help":
        help_text = f"""
📋 الأوامر المتاحة في الخاص:
━━━━━━━━━━━━━━━━━━
• نقاطي - عرض رصيد نقاطك
• رتبتي - عرض رتبتك في الغرف
• وقت - عرض وقت البوت
• شكراً - شكر البوت

للاستفسار تواصل مع الماستر
        """
        await send_pvt_msg(ws, frm, help_text)
    
    elif msg == "نقاطي":
        points = get_user_points(frm)
        await send_pvt_msg(ws, frm, f"💰 رصيد نقاطك: {points} نقطة")
    
    elif msg == "وقت":
        now = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        await send_pvt_msg(ws, frm, f"⏰ الوقت: {now}")
    
    elif msg in ["شكراً", "thanks"]:
        await send_pvt_msg(ws, frm, "❤️ العفو! دائمًا في خدمتك")


async def show_master_private_help(ws, frm, bot_username, master_rooms):
    """عرض أوامر الماستر في الخاص"""
    help_text = f"""
👑 أوامر الماستر في الخاص:
🔹 أوامر الإدارة:
b@user - حظر مستخدم
k@user - طرد مستخدم
m@user - ترقية لعضو
o@user - ترقية لأونر
a@user - ترقية لأدمن
n@user - إزالة الصلاحيات
🔹 أوامر أخرى:
غرفي - عرض غرفك
حالة البوت - حالة البوت
قول رسالة - إرسال رسالة في الغرفة
"""
    await send_pvt_msg(ws, frm, help_text)




async def run_main_bot_isolated():
    """
    تشغيل البوت الرئيسي بشكل منفصل تماماً عن البوتات الفرعية
    """
    # التحقق إذا كان البوت الرئيسي قيد التشغيل بالفعل
    if conn_manager.main_bot_connection is not None:
        print("⚠️ البوت الرئيسي قيد التشغيل بالفعل - تخطي")
        return
    
    print("🚀 بدء تشغيل البوت الرئيسي (منفصل)...")
    
    reconnect_attempts = 0
    max_reconnect_attempts = 10
    
    while reconnect_attempts < max_reconnect_attempts:
        try:
            # اتصال منفصل للبوت الرئيسي
            async with websockets.connect(
                MKATLCHATP,
                ping_interval=25,
                ping_timeout=40,
                close_timeout=20
            ) as ws:
                
                conn_manager.main_bot_connection = ws
                print("✅ البوت الرئيسي متصل")
                
                # تسجيل الدخول
                await login(ws, MAIN_BOT_ID, MAIN_BOT_PWD)
                
                # انتظار تأكيد تسجيل الدخول
                try:
                    response = await asyncio.wait_for(ws.recv(), timeout=15)
                    data = json.loads(response)
                    
                    if data.get('type') == 'success':
                        print("✅ البوت الرئيسي سجل دخول بنجاح")
                        await update_profile(ws)
                        await roomom(ws, data)
                        
                        # إعادة تعيين عد المحاولات
                        reconnect_attempts = 0
                        
                        # معالجة رسائل البوت الرئيسي فقط
                        while True:
                            try:
                                payload = await asyncio.wait_for(ws.recv(), timeout=45)
                                data = json.loads(payload)
                                handler = data.get('handler', '')
                                
                                if handler == 'chat_message':
                                    await handle_main_bot_commands(ws, data)
                                
                            except asyncio.TimeoutError:
                                try:
                                    await ws.ping()
                                except:
                                    break
                                continue
                            except json.JSONDecodeError:
                                continue
                            except websockets.exceptions.ConnectionClosed:
                                print("🔌 انقطع اتصال البوت الرئيسي")
                                break
                                
                except asyncio.TimeoutError:
                    print("⏰ مهلة تسجيل دخول البوت الرئيسي")
                    
        except Exception as e:
            reconnect_attempts += 1
            wait_time = min(5 * (2 ** (reconnect_attempts - 1)), 300)
            print(f"🔄 محاولة إعادة اتصال البوت الرئيسي {reconnect_attempts}/{max_reconnect_attempts} بعد {wait_time} ثانية...")
            await asyncio.sleep(wait_time)
        
        finally:
            # تأكد من إعادة تعيين الاتصال عند الخروج
            conn_manager.main_bot_connection = None
    
    print("❌ توقف البوت الرئيسي بعد فشل جميع المحاولات")

async def monitor_and_restart_stopped_bots():
    """
    مراقبة البوتات المتوقفة وإعادة تشغيل كل بوت بشكل منفصل
    """
    while True:
        try:
            await asyncio.sleep(30)  # فحص كل 30 ثانية
            
            for bot_username, bot_data in list(SUB_BOTS.items()):
                # التحقق إذا كان البوت غير متصل
                if not conn_manager.is_bot_connected(bot_username):
                    last_active = bot_data.get('last_active', 0)
                    current_time = time.time()
                    
                    # إذا توقف لأكثر من دقيقتين
                    if current_time - last_active > 120:
                        print(f"⚠️ [{bot_username}] غير متصل - محاولة إعادة تشغيل منفصلة")
                        
                        rooms = list(bot_data.get('rooms', {}).keys())
                        if rooms:
                            initial_room = rooms[0]
                            is_silent = bot_data.get('silent', False)
                            
                            # إعادة تشغيل البوت في مهمة منفصلة
                            asyncio.create_task(
                                run_sub_bot(bot_username, bot_data['password'], initial_room, is_silent)
                            )
                            
                            # تحديث وقت آخر محاولة
                            SUB_BOTS[bot_username]['last_active'] = current_time
                            save_bots_data()
                            
                            # تأخير بين إعادة تشغيل البوتات
                            await asyncio.sleep(5)
        
        except Exception as e:
            print(f"❌ خطأ في مراقبة البوتات: {str(e)}")
            await asyncio.sleep(60)



async def get_bot_status(bot_username):
    """الحصول على حالة بوت معين"""
    if conn_manager.is_bot_connected(bot_username):
        conn_data = conn_manager.bot_connections.get(bot_username, {})
        last_active = conn_data.get('last_activity', 0)
        time_since = time.time() - last_active
        
        return {
            'connected': True,
            'last_active_seconds': int(time_since),
            'rooms': conn_data.get('rooms', []),
            'reconnect_attempts': conn_data.get('reconnect_attempts', 0)
        }
    return {'connected': False}

async def force_disconnect_bot(bot_username):
    """فصل بوت معين قسراً"""
    await conn_manager.close_bot_connection(bot_username)
    print(f"🔌 تم فصل البوت {bot_username} قسراً")

async def force_reconnect_bot(bot_username):
    """إعادة اتصال بوت معين قسراً"""
    if bot_username in SUB_BOTS:
        bot_data = SUB_BOTS[bot_username]
        rooms = list(bot_data.get('rooms', {}).keys())
        
        if rooms:
            # فصل الاتصال القديم أولاً
            await conn_manager.close_bot_connection(bot_username)
            
            # إعادة الاتصال
            asyncio.create_task(
                run_sub_bot(
                    bot_username, 
                    bot_data['password'], 
                    rooms[0],
                    bot_data.get('silent', False)
                )
            )
            return True
    return False


async def monitor_bots_with_conn_manager():
    """
    مراقبة البوتات باستخدام نظام الاتصالات المنفصلة
    """
    while True:
        try:
            await asyncio.sleep(30)  # فحص كل 30 ثانية
            
            for bot_username, bot_data in list(SUB_BOTS.items()):
                # التحقق من وجود البوت في البيانات
                if bot_data.get('is_deleted', False):
                    continue
                
                # التحقق من اتصال البوت
                is_connected = conn_manager.is_bot_connected(bot_username)
                last_active = bot_data.get('last_active', 0)
                current_time = time.time()
                
                # إذا كان البوت غير متصل وتوقف لأكثر من دقيقتين
                if not is_connected and (current_time - last_active > 120):
                    print(f"⚠️ [{bot_username}] غير متصل - محاولة إعادة تشغيل منفصلة")
                    
                    rooms = list(bot_data.get('rooms', {}).keys())
                    if rooms:
                        initial_room = rooms[0]
                        is_silent = bot_data.get('silent', False)
                        
                        # إعادة تشغيل البوت في مهمة منفصلة
                        asyncio.create_task(
                            run_sub_bot(bot_username, bot_data['password'], initial_room, is_silent)
                        )
                        
                        # تحديث وقت آخر محاولة
                        SUB_BOTS[bot_username]['last_active'] = current_time
                        save_bots_data()
                        
                        # تأخير بين إعادة تشغيل البوتات
                        await asyncio.sleep(5)
        
        except Exception as e:
            print(f"❌ خطأ في مراقبة البوتات: {str(e)}")
            await asyncio.sleep(60)


async def validate_bot_before_start(username):
    """التحقق من صحة بيانات البوت قبل التشغيل"""
    if username not in SUB_BOTS:
        print(f"❌ [{username}] غير موجود في قاعدة البيانات")
        return False
    
    bot_data = SUB_BOTS[username]
    
    # التحقق من عدم حذف البوت
    if bot_data.get('is_deleted', False):
        print(f"❌ [{username}] تم حذفه مسبقاً")
        return False
    
    # التحقق من وجود غرف
    if not bot_data.get('rooms'):
        print(f"❌ [{username}] لا يوجد غرف مسجلة")
        return False
    
    # التحقق من وجود كلمة مرور
    if not bot_data.get('password'):
        print(f"❌ [{username}] كلمة المرور غير موجودة")
        return False
    
    return True

async def cleanup_stale_connections():
    """تنظيف الاتصالات القديمة والمعطلة"""
    while True:
        try:
            await asyncio.sleep(60)  # كل دقيقة
            
            current_time = time.time()
            
            for bot_username in list(conn_manager.bot_connections.keys()):
                conn_data = conn_manager.bot_connections.get(bot_username)
                
                if not conn_data:
                    continue
                
                # التحقق من آخر نشاط (أكثر من 5 دقائق بدون نشاط)
                if current_time - conn_data.get('last_activity', 0) > 300:
                    print(f"🧹 [{bot_username}] اتصال قديم - يتم إغلاقه")
                    await conn_manager.close_bot_connection(bot_username)
                
                # التحقق من وجود البوت في البيانات
                if bot_username not in SUB_BOTS:
                    print(f"🧹 [{bot_username}] بوت غير موجود - يتم إغلاق الاتصال")
                    await conn_manager.close_bot_connection(bot_username)
            
            print(f"🧹 تم تنظيف {len(conn_manager.bot_connections)} اتصال نشط")
            
        except Exception as e:
            print(f"❌ خطأ في تنظيف الاتصالات: {str(e)}")
            await asyncio.sleep(60)


async def monitor_main_bot_health():
    """مراقبة صحة البوت الرئيسي"""
    while True:
        try:
            await asyncio.sleep(30)
            
            if not conn_manager.main_bot_connection:
                print("⚠️ البوت الرئيسي غير متصل - محاولة إعادة التشغيل")
                asyncio.create_task(run_main_bot_isolated())
            
        except Exception as e:
            print(f"❌ خطأ في مراقبة البوت الرئيسي: {str(e)}")
            await asyncio.sleep(30)


async def get_connections_status():
    """الحصول على حالة جميع الاتصالات"""
    status = {
        'main_bot': 'متصل' if conn_manager.main_bot_connection else 'منفصل',
        'sub_bots': {},
        'total_connected': 0
    }
    
    for bot_username, conn_data in conn_manager.bot_connections.items():
        last_active = conn_data.get('last_activity', 0)
        time_since = int(time.time() - last_active)
        
        status['sub_bots'][bot_username] = {
            'connected': True,
            'last_active_seconds': time_since,
            'rooms': conn_data.get('rooms', []),
            'reconnect_attempts': conn_data.get('reconnect_attempts', 0)
        }
        status['total_connected'] += 1
    
    return status




async def handle_room_messages(ws, data, bot_username, is_silent):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    if frm == bot_username or is_silent:
    	return

    # أولا: التحقق والرد على الرسائل المخصصة
    await check_and_reply_to_custom_messages(ws, data, bot_username, is_silent)
    
    # الأنظمة الجديدة
    await handle_gift_commands(ws, data, bot_username, is_silent)
    await handle_treasure_hunt_commands(ws, data, bot_username, is_silent)
    await handle_skills_commands(ws, data, bot_username, is_silent)
    await handle_achievements_commands(ws, data, bot_username, is_silent)

        
        # ============== الألعاب المحترفة الجديدة ==============
        # 2. الألعاب المحترفة
    await handle_professional_roulette_commands(ws, data, bot_username, is_silent)
        
        
        # معالجة الألعاب الجديدة
    await handle_roulette_game(ws, data, bot_username, is_silent)
    await handle_dice_game(ws, data, bot_username, is_silent)
    await handle_coin_game(ws, data, bot_username, is_silent)
    await handle_colors_game(ws, data, bot_username, is_silent)
    await handle_cards_game(ws, data, bot_username, is_silent)
        

    # الأنظمة القديمة (تأكد من عدم تكرارها)
    if is_silent:
        return
        
    # معالجة أوامر التحكم في الألعاب
    if msg.startswith("game@"):
        await handle_game_control_commands(ws, data, bot_username, is_silent)
        return
    
    # معالجة أوامر الحماية أولاً
    if msg.startswith("bn@"):
        await handle_protection_commands(ws, data, bot_username, is_silent)
        return

    # إضافة معالجة أمر تشغيل الموسيقى
    if msg.startswith("تشغيل ") or msg == "سجل التشغيل" or msg == "آخر الأغاني":
        await handle_play_command(ws, data, bot_username, is_silent)
        return
    
  
 
    # في دالة handle_room_messages، أضف:
    
    if msg == "اختلاف":
        await handle_difference_game(ws, data, bot_username, is_silent)
        return
    
    if msg == "اختلاف مساعدة":
        await show_difference_help(ws, room)
        return
    
    # معالجة الأرقام للتخمين
    if room in DIFFERENCE_GAMES and msg.isdigit() and 1 <= int(msg) <= 4:
        await handle_difference_game(ws, data, bot_username, is_silent)
        return



    # إضافة معالجة الأمر s#
    if msg.startswith('s#'):
        await handle_direct_message_command(ws, data, bot_username, is_silent)
        return
    

    
    # معالجة الألعاب الجديدة
    if not is_silent:
        # لعبة الصيد
        if msg in ["صيد", "اصطد"] or msg.startswith("اصطد "):
            await handle_hunting_game(ws, data, bot_username, is_silent)
            return
        
        # لعبة الزراعة
        elif msg in ["مزرعتي", "ازرع", "اسقي", "احصد", "بيع"] or \
             msg.startswith("ازرع ") or msg.startswith("اسقي ") or \
             msg.startswith("احصد "):
            await handle_farming_game(ws, data, bot_username, is_silent)
            return
        
        # لعبة البناء
        elif msg in ["مدينتي", "ابنِ", "وظف", "جمع", "هدم"] or \
             msg.startswith("ابنِ ") or msg.startswith("وظف ") or \
             msg.startswith("هدم "):
            await handle_construction_game(ws, data, bot_username, is_silent)
            return
        
        # لعبة الطبخ
        elif msg in ["مطبخي", "اشتري", "اطبخ", "وصفات", "مكونات"] or \
             msg.startswith("اشتري ") or msg.startswith("اطبخ "):
            await handle_cooking_game(ws, data, bot_username, is_silent)
            return
    


    # أوامر الماسترين الخاصة
    if msg.startswith(("+p@", "+g@", "announce@", "event@", "stats@")):
        await handle_master_special_commands(ws, data, bot_username, is_silent)
        return
    

    
    # **مهم: معالجة الأرقام أولاً**
    if msg in ["1", "2", "3", "4", "5", "6", "7", "8", "9"]:
        print(f"🔢 معالجة رقم: {msg}")
        await handle_music_commands(ws, data, bot_username, is_silent)
        return
    
    # أولا: التحقق والرد على الرسائل المخصصة
    await check_and_reply_to_custom_messages(ws, data, bot_username, is_silent)
    
    # معالجة أوامر الموسيقى المختصرة
    music_shortcuts = {
        "/play": "play ",
        "/p": "play ",
        "/song": "play ",
        "/music": "play ",
        "/audio": "audio ",
        "/broadcast": ".so "
    }
    
    for cmd, full_cmd in music_shortcuts.items():
        if msg.startswith(cmd + " "):
            new_msg = full_cmd + msg[len(cmd)+1:]
            msg = new_msg
            break
    
    # معالجة أوامر الموسيقى
    music_commands = ["play ", "playmusic ", ".so ", "queue ", "showqueue", "skip", "clearqueue", "replay"]
    
    for cmd in music_commands:
        if msg.lower().startswith(cmd) or msg.lower() == cmd:
            print(f"🎵 معالجة أمر موسيقي: {cmd}")
            await handle_music_commands(ws, data, bot_username, is_silent)
            return
    
    
    # أوامر الموسيقى المختصرة
    music_commands = {
        "/play": "play ",
        "/p": "play ",
        "/song": "play ",
        "/music": "play ",
        "/audio": "audio ",
        "/broadcast": ".so "
    }
    
    for cmd, full_cmd in music_commands.items():
        if msg.startswith(cmd + " "):
            new_msg = full_cmd + msg[len(cmd)+1:]
            # استدعاء الدالة الأصلية
            if cmd == "/broadcast":
                msg = ".so " + msg[len(cmd)+1:]
                # معالجة أمر .so
                return await handle_music_command(ws, room, frm, msg)
            else:
                msg = new_msg
                break


# معالجة أوامر التنين
    if msg.lower() in ["shot", "dragon", "تنين"]:
        if msg.lower() == "shot":
            await handle_dragon_hunt(ws, data, bot_username, is_silent)
        else:
            await handle_dragon_info(ws, data, bot_username, is_silent)
        return


# معالجة أوامر الموسيقى

    # معالجة أوامر العقارات
    real_estate_commands = [
        "عقارات", "عقاري", "شراء عقار ", "توظيف عقاري ",
        "إيجارات", "ترقية عقار ", "بيع عقار ", "صيانة عقار ",
        "محفظتي العقارية", "سوق العقارات", "عقارات+", "تحديث السوق"
    ]
    
    for cmd in real_estate_commands:
        if msg.lower().startswith(cmd):
            await handle_real_estate_game(ws, data, bot_username, is_silent)
            return
    
    # معالجة الألعاب الجماعية بين الغرف
    games_handlers = {
        "حرب": handle_war_game,
        "انضم لحرب": handle_war_game,
        "هجوم": handle_war_game,
        "دفاع": handle_war_game,
        "حالة الحرب": handle_war_game,
        "كرة طائرة": handle_volleyball_game,
        "تحدى": handle_volleyball_game,
        "انضم لفريق": handle_volleyball_game,
        "ارسل": handle_volleyball_game,
        "تمر": handle_dates_game,
        "احصد": handle_dates_game,
        "رشوه": handle_bribe_game,
        "رشوة": handle_bribe_game,
        "نقاطي": handle_bribe_game,
        "توب": handle_bribe_game,
        "nx": handle_bribe_game,
        "احصائيات الرشوة": handle_bribe_game,
        "سفرني": handle_travel_game,
        "موقعي": handle_travel_game,
        "رحلاتي": handle_travel_game,
        "رحلاتي+": handle_travel_game,
        "القارات": handle_travel_game,
        "دولة": handle_travel_game,
        "احصائيات السفر": handle_travel_game,
        "مساعدة السفر": handle_travel_game,
        "أمنية": handle_nice_commands,
      "مجاملة": handle_nice_commands,
      "اقتباس": handle_nice_commands,
      "شكرا": handle_nice_commands,
      "طاقة": handle_nice_commands,
      "اهلا": handle_nice_commands,
      "نجمة": handle_star_system,
       "نجومي": handle_star_system,
      "توب النجوم": handle_star_system,
      "دعوة": handle_invite_system,
      "قبول": handle_invite_system,
      "دعواتي": handle_invite_system,
      "تصميم الغرفة": handle_premium_master_commands,
       "إعلان": handle_premium_master_commands,
      "مكافأة": handle_premium_master_commands,
      "إحصائيات متقدمة": handle_premium_master_commands
    }
    

    # التحقق من كل لعبة
    for keyword, handler in games_handlers.items():
        if msg.lower().startswith(keyword) or msg.lower() == keyword:
            await handler(ws, data, bot_username, is_silent)
            return
    
        elif msg.lower() in ["سفرني", "موقعي", "رحلاتي", "رحلاتي+", "القارات", "دولة", "احصائيات السفر", "مساعدة السفر"]:
            await handle_travel_game(ws, data, bot_username, is_silent)
            return
    
    # إضافة الأمر rejoin@
    if msg.startswith("rejoin@"):
        await handle_rejoin_commands(ws, data, bot_username, is_silent)
        return
    
    
    # إضافة معالجة لعبة الشركات
    company_commands = [
        "شركتي", "توظيف ", "تسريح ", "رواتب", 
        "تطوير ", "فرع ", "إحصائيات", "منافسة "
    ]
    
    for cmd in company_commands:
        if msg.lower().startswith(cmd):
            if cmd == "منافسة ":
                await handle_company_competition(ws, data, bot_username, is_silent)
            else:
                await handle_company_game(ws, data, bot_username, is_silent)
            return
    
    # التحقق من أوامر الماسترين أولاً
    if any(msg.startswith(cmd) for cmd in ["+master@", "k#", "m#", "o#", "a#", "n#", "b#", "-master@", "masters", "export@masters"]):
        await handle_room_master_commands(ws, data, bot_username, is_silent)
        return
    
# معالجة أوامر الموسيقى الجديدة

    # معالجة أمر عرض البروفايل p@username
    if msg.startswith("p@"):
        await handle_profile_request_command(ws, data, bot_username, is_silent)
        return
    



    # أولا: التحقق والرد على الرسائل المخصصة
    await check_and_reply_to_custom_messages(ws, data, bot_username, is_silent)
    
    # ثانيا: معالجة أوامر إدارة الردود
    if msg.startswith(("rd@", "l@rd", "d@rd@", "clear@rd")):
        await handle_custom_reply_command(ws, data, bot_username, is_silent)
        return

    if msg.lower() in [".l", "لستة", ".nx", ".count", "العدد", ".staff", "المشرفين"]:
        await handle_user_list_advanced(ws, data, bot_username)
        return


    if msg.startswith("سمعني "):
        await handle_quick_play_command(ws, data, bot_username, is_silent)
        return
    # معالجة أوامر الترحيب أولاً - للبوت الناطق فقط
    if not is_silent and (msg in ["wc!on", "wc!off", "l@wc", "-wc"] or msg.startswith("+wc@")):
        print(f"🎯 [{bot_username}] معالجة أمر الترحيب: {msg}")
        await handle_welcome_setting(ws, data, bot_username)
        return

    # الأوامر المسموحة بدون توثيق
    allowed_commands = ["help", "h1", "h2", "h3", "h4", "h5", "نقاطي", "tt", "tw@", "l!gf"]
    if any(msg.lower().startswith(cmd) for cmd in allowed_commands):
        # السماح بتنفيذ هذه الأوامر بدون توثيق
        pass
        
    # الأوامر التي تتطلب توثيق الحساب
    elif any(msg.lower().startswith(cmd) for cmd in [
        "سمعني", "تشغيل", "سمعى", ".so", "سباق", "لعبه", 
        "حبل", "صراحة", "تيكتاكتو", "ذاكرة", "كلمة", 
        "مسابقة", "مطعم", "سفينه", "gf@"
    ]):
        if not is_user_verified(frm):
            await send_group_msg(ws, room, f"⛔ عذرا حسابك غير موثق ❌\nاذهب الى @{MASTER_ACCOUNT} لكي يتوثق حسابك")
            return

    # التحقق من التوثيق للأوامر المحددة
    restricted_commands = [
        "سمعني", "تشغيل", "سمعى", ".so", "سباق", "لعبه", "حبل", 
        "صراحة", "تيكتاكتو", "ذاكرة", "كلمة", "مسابقة", "مطعم"
    ]
    
    if any(msg.lower().startswith(cmd) for cmd in restricted_commands):
        if not is_user_verified(frm):
            await send_group_msg(ws, room, f"⛔ عذرا حسابك غير موثق ❌\nاذهب الى @{MASTER_ACCOUNT} لكي يتوثق حسابك")
            return


    await handle_battleship_challenge(ws, data, bot_username, is_silent)
    await process_battleship_move(ws, data, bot_username, is_silent)
        # معالجة أوامر الهدايا أولاً
    if msg in ["l!gf"] or msg.startswith("gf@"):
            await handle_gift_commands(ws, data, bot_username, is_silent)
            return
    
    salary_commands = ["راتب", "وظيفة جديدة", "وظيفتي", "قائمة"]
    
    for cmd in salary_commands:
        if msg == cmd:
            await handle_salary_game(ws, data, bot_username, is_silent)
            return
    

# أضف في دالة handle_room_messages الرئيسية
    if msg.lower() in ["راتب", "وظيفة جديدة", "وظيفتي", "قائمة"]:
        await handle_salary_game(ws, data, bot_username, is_silent)
        return
    


    if frm == MASTER_ACCOUNT and msg.startswith("all@"):
        await handle_broadcast_command(ws, data, bot_username, is_silent)
        return

    # معالجة أمر .so (للبوت الناطق فقط)
    # أمر .so للبحث (البث لجميع الغرف)
    if msg.startswith(".so "):
        search_music = msg[4:].strip()
        
        if not search_music:
            await send_group_msg(ws, room, f"🎵┃{frm}┃\n❌ الرجاء كتابة اسم الأغنية بعد .so")
            return
            
        await send_group_msg(ws, room, f"🔍┃{frm}┃\nجاري البحث عن: {search_music}")
        
        # البحث عن الموسيقى
        music_info = await search_music_async(search_music)
        
        if music_info:
            await send_music_to_all_rooms(ws, room, frm, music_info)
        else:
            await send_group_msg(ws, room, 
                f"🎵┃{frm}┃\n"
                f"❌ لم أتمكن من العثور على: {search_music}\n"
                f"💡 حاول:\n"
                f"• استخدام اسم أدق\n"
                f"• إزالة الرموز الخاصة\n"
                f"• البحث باللغة الإنجليزية"
            )
        return
    # معالجة أوامر التشغيل العادية (للبوت الناطق فقط)
   # if msg.startswith(("سمعني ", "تشغيل ", "سمعى")):
   #     search_music = msg.split(" ", 1)[1] if " " in msg else ""
        
   #     if not search_music:
    #        await send_group_msg(ws, room, f"🎵┃{frm}┃\n❌ يرجى كتابة اسم الأغنية")
    #        return
            
   #     await send_group_msg(ws, room, f"🔍┃{frm}┃\nجاري البحث عن الأغنية...")
        
    #    music_info = scrape_music_from_yt(search_music)
        
   #     if music_info:
    #        await send_group_msg(ws, room,
     #           f"🎼┏━━━━━━━━━━━━━━━━━━┓\n"
    #            f"📌┃ العنوان: {music_info['title']}\n"
       #         f"⏳┃ المدة: {music_info['duration']} ثانية\n"
      #          f"👤┃ مطلوبة بواسطة: @{frm}\n"
        #        f"┗━━━━━━━━━━━━━━━━━━┛"
        #    )
      #      await send_group_msg_audio(ws, room, frm, music_info)
     #   else:
       #     await send_group_msg(ws, room, 
        #        f"🎵┃{frm}┃\n"
        #        f"❌ لم يتم العثور على: {search_music}\n"
         #       f"⚠️ يرجى المحاولة باسم آخر"
      #      )
      #  return




    # معالجة أوامر الموسيقى
   # if not is_silent and (msg.startswith("سمعني ") or msg.startswith("تشغيل ") or msg.startswith("سمعى")):
    #    global LAST_MUSIC_URL, last_played_music_url
        
        # استخراج نص البحث
    #    if msg.startswith("سمعني "):
     #       search_music = msg[6:]
     #   elif msg.startswith("تشغيل "):
      #      search_music = msg[5:]
     #   else:
      #      search_music = msg[4:]
        
     #   if not search_music:
      #      await send_group_msg(ws, room, f"【{frm}】\n❌ يرجى تحديد اسم الأغنية")
       #     return
            
      #  await send_group_msg(ws, room, f"﴾{frm}﴿\nجاري البحث عن الأغنية...")
        
      #  music_info = scrape_music_from_yt(search_music)
      #  
     #   if music_info:
      #      LAST_MUSIC_URL = music_info['url']
      #      last_played_music_url = music_info
            
       #     await send_group_msg(ws, room, 
        #        f"🎵 تم العثور على:\n"
         #       f"📌 العنوان: {music_info['title']}\n"
          #      f"⏳ المدة: {music_info['duration']} ثانية\n"
        #        f"🎶 جاري التشغيل..."
       #     )
            
      #      await send_group_msg_audio(ws, room, frm, music_info)
     #   else:
      #      await send_group_msg(ws, room, f"【{frm}】\n❌ لم يتم العثور على نتائج لـ {search_music}")
     #   return



    # معالجة الألعاب الجديدة
    if msg.lower() == "حبل":
        await handle_hangman_game(ws, data, bot_username, is_silent)
        return
    elif msg.lower() == "صراحة":
        await handle_truth_or_dare(ws, data, bot_username, is_silent)
        return
    elif msg.lower() == "تيكتاكتو":
        await handle_tic_tac_toe(ws, data, bot_username, is_silent)
        return
    elif msg.lower() == "ذاكرة":
        await handle_memory_game(ws, data, bot_username, is_silent)
        return

    
    # معالجة أمر عرض المستخدمين
    if msg.lower() in [".l", ".nx"]:
        await handle_list_users_command(ws, data, bot_username, is_silent)
        return

    if not is_silent and msg.lower() in ["help@rd", "hrd"]:
        question = get_random_question()
        await send_group_msg(ws, room, f"""
🔄 *نظام الردود المخصصة*:
├─ `rd@كلمة@رد` - إضافة رد مخصص
├─ `l@rd` - عرض جميع الردود
├─ `d@rd@كلمة` - حذف رد معين
└─ `clear@rd` - حذف جميع الردود
""")



    if not is_silent and msg.lower() in ["h1", "help", "help"]:
        await send_group_msg(ws, room, """
🎵 الموسيقى والتغريدات
- تشغيل + اسم الأغنية
- سمعني + اسم الأغنية
- .so + اسم الغرفة (لجميع الغرف)
- tw@ + نص التغريدة (حفظ تغريدة)
- tt (عرض تغريدة عشوائية)
    
💰 كنز الذهب
يظهر كل ١٦ دقيقة
اكتب "كنز" عند الظهور للفوز
    
للمزيد: h2""")
    
    if not is_silent and msg.lower() in ["h2", "help2", "help2"]:
        await send_group_msg(ws, room, """
🎮 الألعاب الجماعية
الاستثمارات
- استثمار (عرض الأراضي)
- شراء [رقم] (1-3)
- ارضي (عرض أراضيك)
- حصاد [رقم]
- ترقية [رقم]
- بيع [رقم]
    
الألعاب
- سباق (لعبة السباق)
- مطعم (لعبة المطعم)
- كلمة (لعبة الكلمة)
- مسابقة (مسابقة كلمات)
- سفينه (حرب سفن بين غرفتين)""")
    
    if not is_silent and msg.lower() in ["h3"]:
        await send_group_msg(ws, room, """
🐉 التنين والحروب
    
التنين
- shot (هجوم على التنين)
- dragon / تنين (معلومات التنين)
    
الحروب
- حرب (بدء حرب)
- انضم لحرب (دخول الحرب)
- هجوم (هجوم في الحرب)
- دفاع (دفاع في الحرب)
- حالة الحرب (عرض حالة الحرب)""")
    
    if not is_silent and msg.lower() in ["h4"]:
        await send_group_msg(ws, room, """
🏐 الكرة الطائرة
- كرة طائرة (بدء اللعبة)
- تحدى (تحدي فريق)
- انضم لفريق (انضمام للفريق)
- ارسل (تمرير الكرة)""")
    
    if not is_silent and msg.lower() in ["h5"]:
        await send_group_msg(ws, room, """
🧠 الألعاب الفردية
- حبل (الرجل المشنوق)
- صراحة (لعبة الصراحة)
- تيكتاكتو (لعبة XO)
- ذاكرة (لعبة الذاكرة)
- كلمة (لعبة الكلمات)
- مسابقة (مسابقة عامة)""")
    
    if not is_silent and msg.lower() in ["h6"]:
        await send_group_msg(ws, room, """
🏠 نظام العقارات
- عقارات (عرض النظام)
- عقاري (ممتلكاتك)
- شراء عقار (شراء عقار)
- بيع عقار (بيع عقار)
- ترقية عقار (تطوير العقار)
- صيانة عقار (صيانة العقار)
- إيجارات (عرض الدخل)
- محفظتي العقارية (كل العقارات)
- سوق العقارات (أسعار السوق)
- عقارات+ (مميزات إضافية)
- تحديث السوق (تحديث الأسعار)""")
    
    if not is_silent and msg.lower() in ["h7"]:
        await send_group_msg(ws, room, """
🏢 نظام الشركات
- شركتي (معلومات الشركة)
- توظيف اسم (توظيف موظف)
- تسريح اسم (طرد موظف)
- رواتب (عرض الرواتب)
- تطوير (تطوير الشركة)
- فرع (فتح فرع جديد)
- إحصائيات (إحصائيات الشركة)
- منافسة (منافسة الشركات)""")
    
    if not is_silent and msg.lower() in ["h8"]:
        await send_group_msg(ws, room, """
✈️ نظام السفر
- سفرني (السفر لدولة)
- موقعي (موقعك الحالي)
- رحلاتي / رحلاتي+ (سجل الرحلات)
- القارات (عرض القارات)
- دولة (معلومات الدولة)
- احصائيات السفر (تقدمك)
- مساعدة السفر (شرح النظام)""")
    
    if not is_silent and msg.lower() in ["h9"]:
        await send_group_msg(ws, room, """
💼 نظام الوظائف
- راتب (استلام الراتب)
- وظيفة جديدة (الحصول على وظيفة)
- وظيفتي (معلومات عملك)
- قائمة (قائمة الوظائف)""")
    
    if not is_silent and msg.lower() in ["h10"]:
        await send_group_msg(ws, room, """
🌟 التفاعل الاجتماعي
- أمنية (أمنية عشوائية)
- مجاملة (مجاملة لطيفة)
- اقتباس (اقتباس جميل)
- شكرا (رد الشكر)
- اهلا (ترحيب)
- طاقة (طاقة يومية)""")
    
    if not is_silent and msg.lower() in ["h11"]:
        await send_group_msg(ws, room, """
⭐ النجوم والهدايا
- نجمة (إعطاء نجمة)
- نجومي (رصيد النجوم)
- توب النجوم (الأعلى نقاطاً)
- l!gf (عرض الهدايا)
- gf@اسم (إرسال هدية)""")
    
    if not is_silent and msg.lower() in ["h12"]:
        await send_group_msg(ws, room, """
🛠️ أدوات الإدارة
- +master@اسم (إضافة ماستر)
- -master@اسم (إزالة ماستر)
- masters (قائمة الماسترز)
- export@masters (تصدير القائمة)
- all@رسالة (إعلان عام)""")
    
    if not is_silent and msg.lower() in ["h13"]:
        await send_group_msg(ws, room, """
🎮 ألعاب المحاكاة
    
🏹 لعبة الصيد
- صيد (بدء رحلة صيد)
- اصطد [حيوان] (محاولة صيد)
    
🌾 لعبة الزراعة
- مزرعتي (عرض المزرعة)
- ازرع [محصول] (زراعة محصول)
- اسقي [رقم] (ري الحقل)
- احصد [رقم] (حصاد المحصول)
- بيع (بيع المحاصيل)
    
🏗️ لعبة البناء
- مدينتي (عرض المدينة)
- ابنِ [مبنى] (بناء جديد)
- وظف [رقم] [عامل] (توظيف عامل)
- جمع (جمع الأرباح)
- هدم [رقم] (هدم مبنى)
    
👨‍🍳 لعبة الطبخ
- مطبخي (عرض المطبخ)
- اشتري [مكون] [كمية] (شراء مكونات)
- اطبخ [وصفة] (تحضير وجبة)
- وصفات (عرض الوصفات)
- مكونات (عرض المكونات)""")
        return





    if not is_silent and msg.lower() in ["س", ".س", "سؤال"]:
        question = get_random_question()
        await send_group_msg(ws, room, f"{frm}:\n{question}")
        return
    
    # معالجة أوامر الاستثمار
    if msg.lower() in ["استثمار", "ارضي"] or msg.startswith("شراء ") or msg.startswith("حصاد ") or msg.startswith("بيع ") or msg.startswith("ترقية "):
        await handle_investment_commands(ws, data, bot_username, is_silent)
        return
    
    # معالجة مطالبة الكنز
    if msg.lower() == "كنز":
        await handle_treasure_claim(ws, data, bot_username, is_silent)
        return
    
    # معالجة ألعاب الكلمات
    if msg == "كلمة" or (room in WORD_GAMES and not WORD_GAMES[room]['winner']):
        await handle_word_game(ws, data, bot_username, is_silent)
        return
    
    # معالجة المسابقات الرياضية
    if msg == "مسابقة" or (room in MATH_QUIZZES and not MATH_QUIZZES[room]['winner']):
        await handle_math_quiz(ws, data, bot_username, is_silent)
        return
    
    # معالجة لعبة المطعم
    if msg == "مطعم" or msg.startswith("طلب "):
        await handle_restaurant_game(ws, data, bot_username, is_silent)
        return
    
    await handle_race_commands(ws, data, bot_username, is_silent)
    await handle_room_challenge(ws, data, bot_username, is_silent)
    await process_challenge_answers(ws, data, bot_username)
    if is_silent: return
    
    if any(msg.startswith(cmd) for cmd in ['o!', 'a!', 'm!', 'b!', 'k!', 'mas!', 'unmas!']):
        await handle_admin_commands(ws, data, bot_username, is_silent)
        return
    
    # معالجة أوامر الترحيب
    if msg in ["wc!on", "wc!off", "+wc@", "l@wc", "-wc"]:
        await handle_welcome_setting(ws, data, bot_username)
        return
    
    if msg.lower() == 'tt':
        await send_random_tweet(ws, room)
        return
    elif msg.startswith('tw@'):
        tweet_text = msg[3:].strip()
        if tweet_text:
            add_tweet(frm, room, tweet_text)
            await send_group_msg(ws, room, f"تم حفظ تغريدتك @{frm} ✅")
        else:
            await send_group_msg(ws, room, f"@{frm} يرجى كتابة التغريدة بعد tw@")
        return
    
    if is_silent:
        return
    
    if msg.lower().startswith('مرحبا') or msg.lower().startswith('اهلا'):
        response = random.choice(["أهلاً بك!", "مرحباً!", "أهلاً وسهلاً!"])
        await send_group_msg(ws, room, f"{response} {frm}")
    elif msg.lower().startswith('السلام عليكم'):
        await send_group_msg(ws, room, f"وعليكم السلام ورحمة الله {frm}")



# المتغيرات الأساسية
USER_LISTS_CACHE = {}  # {room: {bot_username: {"data": [], "index": 0, "time": timestamp}}}


def load_custom_replies():
    """تحميل الردود المخصصة من الملف"""
    global CUSTOM_REPLIES
    try:
        if os.path.exists(CUSTOM_REPLIES_FILE):
            with open(CUSTOM_REPLIES_FILE, 'r', encoding='utf-8') as f:
                CUSTOM_REPLIES = json.load(f)
            print(f"✅ تم تحميل {sum(len(rooms) for rooms in CUSTOM_REPLIES.values())} رد مخصص")
    except Exception as e:
        print(f"❌ خطأ في تحميل الردود: {e}")
        CUSTOM_REPLIES = {}

def save_custom_replies():
    """حفظ الردود المخصصة إلى الملف"""
    try:
        with open(CUSTOM_REPLIES_FILE, 'w', encoding='utf-8') as f:
            json.dump(CUSTOM_REPLIES, f, ensure_ascii=False, indent=2)
        print(f"✅ تم حفظ الردود المخصصة")
    except Exception as e:
        print(f"❌ خطأ في حفظ الردود: {e}")

async def handle_custom_reply_command(ws, data, bot_username, is_silent):
    """معالجة أوامر إدارة الردود المخصصة"""
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')

    
    print(f"🔧 [{bot_username}] معالجة أمر الردود: {msg} من {frm} في {room}")
    
    
    # التحقق من صلاحيات المستخدم باستخدام النظام الجديد
    if not await is_room_master(frm, bot_username, room):
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        return
    
 
    print(f"🔧 [{bot_username}] معالجة أمر الردود: {msg} من {frm} في {room}")
    
    # الحصول على معلومات البوت
    bot_info = SUB_BOTS.get(bot_username, {})
    if not bot_info:
        return
    
    room_info = bot_info.get('rooms', {}).get(room, {})
    if not room_info:
        return
    
    # التحقق من صلاحيات المستخدم
    master_user = room_info.get('master')
    additional_masters = room_info.get('additional_masters', [])
    is_master = (frm == master_user) or (frm in additional_masters)
    
    if not is_master:
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        return
    
    print(f"✅ [{bot_username}] {frm} لديه صلاحيات الماستر")
    
    # إضافة رد جديد rd@الكلمة@الرد
    if msg.startswith("rd@"):
        try:
            parts = msg.split("@", 2)
            if len(parts) == 3:
                keyword = parts[1].strip().lower()
                reply = parts[2].strip()
                
                # التحقق من أن الرد غير فارغ
                if not keyword or not reply:
                    await send_group_msg(ws, room, "⚠️ يجب إدخال كلمة ورد!")
                    return
                
                # تهيئة هيكل البيانات إذا لزم الأمر
                if bot_username not in CUSTOM_REPLIES:
                    CUSTOM_REPLIES[bot_username] = {}
                if room not in CUSTOM_REPLIES[bot_username]:
                    CUSTOM_REPLIES[bot_username][room] = {}
                
                # حفظ الرد
                CUSTOM_REPLIES[bot_username][room][keyword] = reply
                save_custom_replies()  # حفظ في الملف
                
                # حفظ معلومات إضافية للنظام
                reply_info = {
                    "keyword": keyword,
                    "reply": reply,
                    "added_by": frm,
                    "room": room,
                    "bot": bot_username,
                    "timestamp": datetime.now().isoformat()
                }
                await save_reply_to_system_log(reply_info)
                
                await send_group_msg(ws, room, 
                    f"✅ تم إضافة رد مخصص:\n"
                    f"الكلمة: {keyword}\n"
                    f"الرد: {reply}\n"
                    f"✅ سيتم الرد تلقائياً عند كتابة هذه الكلمة"
                )
                print(f"✅ [{bot_username}] تم إضافة رد: {keyword} -> {reply} في غرفة {room}")
            else:
                await send_group_msg(ws, room, "⚠️ صيغة خاطئة! استخدم: rd@الكلمة@الرد")
        except Exception as e:
            error_msg = f"⚠️ خطأ في إضافة الرد: {str(e)}"
            await send_group_msg(ws, room, error_msg)
            print(f"❌ [{bot_username}] {error_msg}")
    
    # عرض قائمة الردود l@rd
    elif msg == "l@rd":
        print(f"📋 [{bot_username}] عرض قائمة الردود")
        if (bot_username in CUSTOM_REPLIES and 
            room in CUSTOM_REPLIES[bot_username]):
            replies = CUSTOM_REPLIES[bot_username][room]
            if replies:
                reply_list = "\n".join([f"🔹 {kw}: {reply}" for kw, reply in replies.items()])
                await send_group_msg(ws, room, 
                    f"📋 الردود المخصصة للغرفة {room}:\n"
                    f"{reply_list}\n"
                    f"المجموع: {len(replies)} رد"
                )
                print(f"📋 [{bot_username}] عرض {len(replies)} رد")
            else:
                await send_group_msg(ws, room, "⚠️ لا توجد ردود مخصصة في هذه الغرفة")
                print(f"⚠️ [{bot_username}] لا توجد ردود مخصصة")
        else:
            await send_group_msg(ws, room, "⚠️ لا توجد ردود مخصصة في هذه الغرفة")
            print(f"⚠️ [{bot_username}] لا توجد ردود مخصصة")
    
    # حذف رد d@rd@الكلمة
    elif msg.startswith("d@rd@"):
        try:
            keyword = msg.split("@")[2].strip().lower()
            
            if (bot_username in CUSTOM_REPLIES and 
                room in CUSTOM_REPLIES[bot_username] and
                keyword in CUSTOM_REPLIES[bot_username][room]):
                
                deleted_reply = CUSTOM_REPLIES[bot_username][room][keyword]
                del CUSTOM_REPLIES[bot_username][room][keyword]
                
                # إذا أصبحت قائمة الردود فارغة، تنظيف الهيكل
                if not CUSTOM_REPLIES[bot_username][room]:
                    del CUSTOM_REPLIES[bot_username][room]
                if not CUSTOM_REPLIES[bot_username]:
                    del CUSTOM_REPLIES[bot_username]
                
                save_custom_replies()  # حفظ في الملف
                
                # تسجيل الحذف في سجل النظام
                await log_reply_deletion(bot_username, room, keyword, frm)
                
                await send_group_msg(ws, room, 
                    f"🗑️ تم حذف الرد:\n"
                    f"الكلمة: {keyword}\n"
                    f"الرد المحذوف: {deleted_reply}"
                )
                print(f"🗑️ [{bot_username}] تم حذف رد: {keyword} من غرفة {room}")
            else:
                await send_group_msg(ws, room, f"⚠️ لا يوجد رد لكلمة '{keyword}'")
                print(f"⚠️ [{bot_username}] محاولة حذف رد غير موجود: {keyword}")
        except Exception as e:
            error_msg = f"⚠️ خطأ في حذف الرد: {str(e)}"
            await send_group_msg(ws, room, error_msg)
            print(f"❌ [{bot_username}] {error_msg}")
    
    # حذف جميع الردود clear@rd
    elif msg == "clear@rd":
        print(f"🧹 [{bot_username}] محاولة حذف جميع الردود")
        if (bot_username in CUSTOM_REPLIES and 
            room in CUSTOM_REPLIES[bot_username]):
            
            count = len(CUSTOM_REPLIES[bot_username][room])
            del CUSTOM_REPLIES[bot_username][room]
            
            # تنظيف الهيكل إذا لزم الأمر
            if not CUSTOM_REPLIES[bot_username]:
                del CUSTOM_REPLIES[bot_username]
            
            save_custom_replies()  # حفظ في الملف
            
            # تسجيل الحذف الكلي
            await log_all_replies_deletion(bot_username, room, count, frm)
            
            await send_group_msg(ws, room, f"🧹 تم حذف جميع الردود ({count} رد)")
            print(f"🧹 [{bot_username}] تم حذف {count} رد من غرفة {room}")
        else:
            await send_group_msg(ws, room, "⚠️ لا توجد ردود لحذفها")
            print(f"⚠️ [{bot_username}] لا توجد ردود للحذف")





async def check_and_reply_to_custom_messages(ws, data, bot_username, is_silent):
    """التحقق والرد على الرسائل المخصصة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # تجاهل إذا كان المرسل هو البوت نفسه
    if frm == bot_username:
        return
    
    # التحقق من وجود ردود مخصصة للبوت والغرفة
    if (bot_username in CUSTOM_REPLIES and 
        room in CUSTOM_REPLIES[bot_username]):
        
        # البحث عن كلمة مطابقة (دقة كاملة أو جزئية)
        msg_lower = msg.lower()
        replies = CUSTOM_REPLIES[bot_username][room]
        
        for keyword, reply in replies.items():
            if keyword in msg_lower:
                # تأخير بسيط للطبيعية
                await asyncio.sleep(0.5)
                await send_group_msg(ws, room, f"{reply}")
                print(f"🤖 [{bot_username}] رد تلقائي على '{keyword}' من {frm}: {reply}")
                break  # نوقف بعد أول تطابق

async def save_reply_to_system_log(reply_info):
    """حفظ معلومات الرد في سجل النظام"""
    try:
        log_file = "system_replies_log.json"
        log_data = []
        
        if os.path.exists(log_file):
            with open(log_file, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
        
        log_data.append(reply_info)
        
        # حفظ آخر 1000 سجل فقط
        if len(log_data) > 1000:
            log_data = log_data[-1000:]
        
        with open(log_file, 'w', encoding='utf-8') as f:
            json.dump(log_data, f, ensure_ascii=False, indent=2)
        
        print(f"📝 تم تسجيل الرد في سجل النظام: {reply_info['keyword']}")
    except Exception as e:
        print(f"❌ خطأ في تسجيل سجل النظام: {e}")

async def log_reply_deletion(bot_username, room, keyword, deleted_by):
    """تسجيل حذف رد في سجل النظام"""
    try:
        log_file = "system_replies_log.json"
        log_data = []
        
        if os.path.exists(log_file):
            with open(log_file, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
        
        deletion_log = {
            "action": "delete",
            "bot": bot_username,
            "room": room,
            "keyword": keyword,
            "deleted_by": deleted_by,
            "timestamp": datetime.now().isoformat()
        }
        
        log_data.append(deletion_log)
        
        with open(log_file, 'w', encoding='utf-8') as f:
            json.dump(log_data, f, ensure_ascii=False, indent=2)
        
        print(f"🗑️ تم تسجيل حذف الرد: {keyword}")
    except Exception as e:
        print(f"❌ خطأ في تسجيل حذف الرد: {e}")

async def log_all_replies_deletion(bot_username, room, count, deleted_by):
    """تسجيل حذف جميع الردود في سجل النظام"""
    try:
        log_file = "system_replies_log.json"
        log_data = []
        
        if os.path.exists(log_file):
            with open(log_file, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
        
        deletion_log = {
            "action": "delete_all",
            "bot": bot_username,
            "room": room,
            "count": count,
            "deleted_by": deleted_by,
            "timestamp": datetime.now().isoformat()
        }
        
        log_data.append(deletion_log)
        
        with open(log_file, 'w', encoding='utf-8') as f:
            json.dump(log_data, f, ensure_ascii=False, indent=2)
        
        print(f"🧹 تم تسجيل حذف {count} رد")
    except Exception as e:
        print(f"❌ خطأ في تسجيل حذف جميع الردود: {e}")


async def get_room_users_directly(ws, room):
    """الحصول على المستخدمين مباشرة من سيرفر chatp.net"""
    try:
        # إرسال طلب للحصول على مستخدمي الغرفة
        request_id = gen_random_str(20)
        request_data = {
            "handler": "room_users",
            "id": request_id,
            "room": room
        }
        
        await ws.send(json.dumps(request_data, ensure_ascii=False))
        
        # انتظار الرد (مهلة 5 ثواني)
        response = await asyncio.wait_for(ws.recv(), timeout=5.0)
        response_data = json.loads(response)
        
        if response_data.get("type") == "users_list":
            users = response_data.get("users", [])
            return [user["username"] for user in users if "username" in user]
        
        return []
        
    except asyncio.TimeoutError:
        print(f"⏰ انتهت المهلة في الحصول على مستخدمي الغرفة {room}")
        return []
    except Exception as e:
        print(f"❌ خطأ في الحصول على مستخدمي الغرفة: {str(e)}")
        return []

async def get_room_users_from_events(room):
    """الحصول على المستخدمين من الأحداث المخزنة"""
    # يمكنك تخزين المستخدمين عند دخولهم/خروجهم
    if room in ROOM_USERS_CACHE:
        return list(ROOM_USERS_CACHE[room].keys())
    return []

async def get_active_users(ws, room):
    """الحصول على المستخدمين النشطين"""
    try:
        # محاولة الحصول المباشر
        direct_users = await get_room_users_directly(ws, room)
        if direct_users:
            return direct_users
        
        # إذا فشل، استخدام المخزن المؤقت
        cached_users = await get_room_users_from_events(room)
        return cached_users
        
    except Exception as e:
        print(f"❌ خطأ في الحصول على المستخدمين النشطين: {str(e)}")
        return []



async def verify_bot_credentials(username, password):
    """دالة متقدمة للتحقق من صحة بيانات الدخول"""
    try:
        async with websockets.connect(
            MKATLCHATP,
            ping_interval=10,
            ping_timeout=15,
            close_timeout=10
        ) as ws:
            # إرسال بيانات الدخول
            await ws.send(json.dumps({
                "handler": HANDLER_LOGIN,
                "id": f"auth_check_{int(time.time())}",
                "username": username,
                "password": password
            }))

            try:
                # انتظار الرد لمدة 10 ثواني كحد أقصى
                response = await asyncio.wait_for(ws.recv(), timeout=10)
                data = json.loads(response)
                
                if data.get('type') == 'success':
                    return True, "تم التحقق بنجاح"
                else:
                    error_msg = data.get('message', 'بيانات الدخول غير صحيحة')
                    return False, error_msg
                    
            except asyncio.TimeoutError:
                return False, "انتهت المهلة دون استجابة من السيرفر"
                
    except websockets.exceptions.ConnectionClosedError as e:
        return False, f"انقطع الاتصال بالخادم (Code: {e.code})"
    except Exception as e:
        return False, f"خطأ في الاتصال: {str(e)}"


def log_error(error_data):
    """تسجيل الأخطاء في ملف"""
    try:
        with open("bot_errors.log", "a", encoding="utf-8") as f:
            f.write(json.dumps(error_data, ensure_ascii=False) + "\n")
    except Exception as e:
        print(f"Failed to log error: {str(e)}")


async def create_sub_bot(ws, user, username, password, room, is_silent=False):
    """
    إنشاء بوت فرعي مع التحقق من الصلاحية
    """
    # التحقق من المدخلات الأساسية
    if not all([username, password, room]):
        await send_pvt_msg(ws, user, "❌ يرجى إدخال جميع البيانات المطلوبة")
        return False, "بيانات ناقصة"

    # التحقق من صيغة اسم المستخدم
   # if not re.match(r"^[a-zA-Z0-9_.ا-ي∆~|]{3,20}$", username):
   #     await send_pvt_msg(ws, user, "⚠️ اسم المستخدم يجب أن يحتوي على 3-20 حرف (أنجليزية، أرقام، _)")
     #   return False, "صيغة اسم مستخدم غير صحيحة"

    # التحقق من طول كلمة المرور
    if len(password) < 6:
        await send_pvt_msg(ws, user, "🔒 كلمة المرور يجب أن تكون 6 أحرف على الأقل")
        return False, "كلمة مرور قصيرة"

    # التحقق من عدم وجود البوت مسبقاً
    if username in SUB_BOTS:
        creator = next(iter(SUB_BOTS[username]['rooms'].values()))['master']
        await send_pvt_msg(ws, user, f"⛔ البوت @{username} مسجل مسبقاً بواسطة @{creator}")
        return False, "البوت موجود مسبقاً"

    # بدء عملية التحقق
    await send_pvt_msg(ws, user, "🔍 جاري التحقق من بيانات الحساب...")

    is_valid, validation_msg = await verify_bot_credentials(username, password)
    
    if not is_valid:
        error_msg = f"""
❌ فشل في التحقق من الحساب:
{validation_msg}

الأسباب المحتملة:
1. بيانات الدخول غير صحيحة
2. الحساب محظور مؤقتاً
3. مشكلة في اتصال السيرفر
"""
        await send_pvt_msg(ws, user, error_msg)
        log_error({
            "user": user,
            "bot_username": username,
            "error": validation_msg,
            "timestamp": datetime.now().isoformat()
        })
        return False, validation_msg

    # إنشاء البوت بعد التحقق الناجح
    try:
        SUB_BOTS[username] = {
            'password': password,
            'silent': is_silent,
            'rooms': {
                room: {
                    'master': user,
                    'additional_masters': [],
                    'welcome_settings': {
                        'enabled': not is_silent
                    }
                }
            },
            'created_at': datetime.now().isoformat(),
            'status': 'active'
        }
        

        save_bots_data()
        save_room_masters()  # حفظ الماسترين
        asyncio.create_task(run_sub_bot(username, password, room, is_silent))

        success_msg = f"""
🎉 تم إنشاء البوت بنجاح!

━━━━━━━━━━━━━━━━━━
📌 معلومات البوت:
• النوع: {'بوت صامت 🤫' if is_silent else 'بوت ناطق 🔊'}
• اليوزر: @{username}
• الغرفة: {room}
• المالك: @{user}
• الوقت: {datetime.now().strftime("%Y-%m-%d %H:%M")}
"""
        return True, success_msg
        
    except Exception as e:
        error_id = str(uuid.uuid4())[:8]
        error_msg = f"""
⚠️ حدث خطأ غير متوقع (Error ID: {error_id})

الخطأ: {str(e)}

يرجى إعادة المحاولة لاحقاً أو التواصل مع الدعم
وذكر رقم الخطأ: {error_id}
"""
        await send_pvt_msg(ws, user, error_msg)
        log_error({
            "error_id": error_id,
            "exception": str(e),
            "traceback": traceback.format_exc(),
            "timestamp": datetime.now().isoformat()
        })
        return False, str(e)









async def add_master(ws, bot_username, room, requester, new_master):
    if bot_username not in SUB_BOTS:
        await send_group_msg(ws, room, "⚠️ البوت غير موجود")
        return
    
    room_info = SUB_BOTS[bot_username]['rooms'].get(room, {})
    master_user = room_info.get('master')
    
    print(f"👑 [{bot_username}] محاولة إضافة ماستر: {requester} يريد إضافة {new_master}")
    print(f"👑 [{bot_username}] الماستر الرئيسي: {master_user}")
    
    # التحقق من أن الطالب هو الماستر الرئيسي
    if requester != master_user:
        print(f"⛔ [{bot_username}] {requester} ليس الماستر الرئيسي")
        await send_group_msg(ws, room, f"⚠️ فقط الماستر الرئيسي @{master_user} يمكنه إضافة مدراء جدد")
        return
    
    if 'additional_masters' not in SUB_BOTS[bot_username]['rooms'][room]:
        SUB_BOTS[bot_username]['rooms'][room]['additional_masters'] = []
    
    # التحقق من عدم وجود المستخدم بالفعل في القائمة
    if new_master in SUB_BOTS[bot_username]['rooms'][room]['additional_masters']:
        await send_group_msg(ws, room, f"⚠️ المستخدم @{new_master} لديه بالفعل صلاحيات التحكم")
        return
    
    # إضافة المستخدم الجديد
    SUB_BOTS[bot_username]['rooms'][room]['additional_masters'].append(new_master)
    save_bots_data()
    
    print(f"✅ [{bot_username}] تم إضافة {new_master} كماستر إضافي")
    await send_group_msg(ws, room, f"""
✅ تم منح @{new_master} صلاحيات التحكم بالبوت

🔹 يمكنه الآن استخدام أوامر الترحيب:
- wc!on : تفعيل الترحيب
- wc!off : إيقاف الترحيب
- +wc@رسالة : إضافة رسالة ترحيب
- l@wc : عرض رسالة الترحيب
- -wc : حذف رسالة الترحيب
    """)



# دوال إدارة الماستر
async def add_master_user(ws, room, requester, target_user):
    """
    إضافة مستخدم إلى قائمة الماستر
    """
    # التحقق من صلاحيات المستخدم الطالب
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية إضافة مدراء")
        return False
    
    # التحقق إذا كان المستخدم موجوداً في الغرفة
    room_users = await get_room_users(ws, room)
    if target_user not in room_users:
        await send_group_msg(ws, room, f"⚠️ المستخدم @{target_user} غير موجود في الغرفة")
        return False
    
    # إضافة المستخدم إلى قائمة الماستر
    if await add_user_to_masters(room, target_user):
        await send_group_msg(ws, room, f"✅ تمت ترقية @{target_user} إلى ماستر بنجاح")
        return True
    else:
        await send_group_msg(ws, room, f"⚠️ @{target_user} هو ماستر بالفعل")
        return False

async def remove_master_user(ws, room, requester, target_user):
    """
    إزالة مستخدم من قائمة الماستر
    """
    # التحقق من صلاحيات المستخدم الطالب
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية إزالة مدراء")
        return False
    
    # التحقق إذا كان المستخدم موجوداً في قائمة الماستر
    if await remove_user_from_masters(room, target_user):
        await send_group_msg(ws, room, f"✅ تمت إزالة @{target_user} من الماستر بنجاح")
        return True
    else:
        await send_group_msg(ws, room, f"⚠️ @{target_user} غير موجود في قائمة الماستر")
        return False

async def list_masters(ws, room):
    """
    عرض قائمة الماستر الحاليين
    """
    masters = await get_room_masters(room)
    if not masters:
        await send_group_msg(ws, room, "⚠️ لا يوجد مدراء في هذه الغرفة حالياً")
        return
    
    master_list = "\n".join([f"🔹 {i+1}. @{master}" for i, master in enumerate(masters)])
    await send_group_msg(ws, room, f"👑 قائمة مدراء الغرفة:\n{master_list}")

# دوال إدارة الأعضاء
async def kick_user(ws, room, requester, target_user):
    """
    طرد مستخدم من الغرفة
    """
    # التحقق من صلاحيات المستخدم الطالب
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية الطرد")
        return False
    
    # التحقق إذا كان المستخدم موجوداً في الغرفة
    room_users = await get_room_users(ws, room)
    if target_user not in room_users:
        await send_group_msg(ws, room, f"⚠️ المستخدم @{target_user} غير موجود في الغرفة")
        return False
    
    # تنفيذ الطرد
    await change_user_role(ws, room, target_user, TARGET_ROLE_KICK, requester)
    await send_group_msg(ws, room, f"🚪 تم طرد @{target_user} من الغرفة بواسطة @{requester}")
    return True

async def ban_user(ws, room, requester, target_user, reason=""):
    """
    حظر مستخدم من الغرفة
    """
    # التحقق من صلاحيات المستخدم الطالب
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية الحظر")
        return False
    
    # التحقق إذا كان المستخدم موجوداً في الغرفة
    room_users = await get_room_users(ws, room)
    if target_user not in room_users:
        await send_group_msg(ws, room, f"⚠️ المستخدم @{target_user} غير موجود في الغرفة")
        return False
    
    # تنفيذ الحظر
    await change_user_role(ws, room, target_user, TARGET_ROLE_BAN, requester)
    
    # تسجيل سبب الحظر
    await save_ban_reason(target_user, reason)
    
    ban_msg = f"⛔ تم حظر @{target_user} من الغرفة بواسطة @{requester}"
    if reason:
        ban_msg += f"\nالسبب: {reason}"
    
    await send_group_msg(ws, room, ban_msg)
    return True

async def check_ban_reason(ws, room, requester, target_user):
    """
    التحقق من سبب حظر مستخدم
    """
    reason = await get_ban_reason(target_user)
    if reason:
        await send_group_msg(ws, room, f"📝 سبب حظر @{target_user}: {reason}")
    else:
        await send_group_msg(ws, room, f"⚠️ لا يوجد سبب مسجل لحظر @{target_user}")

# دوال تغيير الرتب
async def change_user_role(ws, room, target_user, new_role, requester):
    """
    تغيير رتبة مستخدم في الغرفة
    """
    role_names = {
        TARGET_ROLE_OWNER: "أونر",
        TARGET_ROLE_ADMIN: "أدمن",
        TARGET_ROLE_MEMBER: "عضو",
        TARGET_ROLE_USER: "مستخدم عادي",
        TARGET_ROLE_KICK: "طرد",
        TARGET_ROLE_BAN: "حظر"
    }
    
    # التحقق من الصلاحيات
    if not await can_change_role(requester, new_role, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تغيير الرتب إلى {role_names.get(new_role, new_role)}")
        return False
    
    # تنفيذ تغيير الرتبة
    json_body = {
        HANDLER: HANDLER_ROOM_ADMIN if new_role in [TARGET_ROLE_OWNER, TARGET_ROLE_ADMIN, TARGET_ROLE_MEMBER] else HANDLER_ROOM_OUTCAST,
        ID: gen_random_str(20),
        TYPE: CHANGE_ROLE,
        "room": room,
        "username": target_user,
        "role": new_role
    }
    
    await ws.send(json.dumps(json_body))
    await send_group_msg(ws, room, f"✅ تم تغيير رتبة @{target_user} إلى {role_names.get(new_role, new_role)} بواسطة @{requester}")
    return True

# دوال الإعدادات التلقائية
async def toggle_auto_member(ws, room, requester, enable):
    """
    تفعيل/تعطيل العضوية التلقائية
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل هذا الإعداد")
        return False
    
    await set_room_setting(room, "auto_member", enable)
    status = "مفعّل" if enable else "معطّل"
    await send_group_msg(ws, room, f"⚙️ تم {status} نظام العضوية التلقائية بواسطة @{requester}")
    return True

async def toggle_auto_ban(ws, room, requester, enable):
    """
    تفعيل/تعطيل الحظر التلقائي
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل هذا الإعداد")
        return False
    
    await set_room_setting(room, "auto_ban", enable)
    status = "مفعّل" if enable else "معطّل"
    await send_group_msg(ws, room, f"⚙️ تم {status} نظام الحظر التلقائي بواسطة @{requester}")
    return True

async def toggle_welcome_message(ws, room, requester, enable):
    """
    تفعيل/تعطيل رسالة الترحيب
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل هذا الإعداد")
        return False
    
    await set_room_setting(room, "welcome_message", enable)
    status = "مفعّل" if enable else "معطّل"
    await send_group_msg(ws, room, f"⚙️ تم {status} رسائل الترحيب بواسطة @{requester}")
    return True

async def set_welcome_message(ws, room, requester, message):
    """
    تعيين رسالة ترحيب مخصصة
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل رسالة الترحيب")
        return False
    
    if len(message) > 200:
        await send_group_msg(ws, room, "⚠️ رسالة الترحيب يجب أن تكون أقل من 200 حرف")
        return False
    
    await set_room_setting(room, "custom_welcome", message)
    await send_group_msg(ws, room, f"✅ تم تعيين رسالة الترحيب المخصصة بنجاح بواسطة @{requester}")
    return True

async def toggle_spin_game(ws, room, requester, enable):
    """
    تفعيل/تعطيل لعبة السبين
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل هذا الإعداد")
        return False
    
    await set_room_setting(room, "spin_game", enable)
    status = "مفعّل" if enable else "معطّل"
    await send_group_msg(ws, room, f"🎲 تم {status} لعبة السبين بواسطة @{requester}")
    return True

# دوال التحقق والمعلومات
async def check_user_profile(ws, room, requester, target_user):
    """
    عرض معلومات مستخدم
    """
    profile = await get_user_profile(target_user)
    if not profile:
        await send_group_msg(ws, room, f"⚠️ لا يمكن العثور على معلومات لـ @{target_user}")
        return False
    
    profile_msg = (
        f"📋 معلومات المستخدم @{target_user}:\n"
        f"🆔 ID: {profile.get('id', 'غير معروف')}\n"
        f"📅 تاريخ التسجيل: {profile.get('join_date', 'غير معروف')}\n"
        f"🏷️ الرتبة الحالية: {profile.get('role', 'مستخدم عادي')}\n"
        f"📊 عدد النقاط: {profile.get('points', 0)}"
    )
    
    await send_group_msg(ws, room, profile_msg)
    return True

async def show_recent_visitors(ws, room, requester):
    """
    عرض آخر الزوار
    """
    visitors = await get_recent_visitors(room)
    if not visitors:
        await send_group_msg(ws, room, "⚠️ لا يوجد زوار مسجلين حديثاً")
        return False
    
    visitors_list = "\n".join([f"🔹 {i+1}. @{visitor['username']} ({visitor['time']})" for i, visitor in enumerate(visitors[:10])])
    await send_group_msg(ws, room, f"👥 آخر 10 زوار للغرفة:\n{visitors_list}")
    return True

async def check_user_rooms(ws, room, requester, target_user):
    """
    التحقق من الغرف التي يوجد بها المستخدم
    """
    rooms = await get_user_rooms(target_user)
    if not rooms:
        await send_group_msg(ws, room, f"⚠️ @{target_user} غير موجود في أي غرفة حالياً")
        return False
    
    rooms_list = "\n".join([f"🔹 {i+1}. {room_name}" for i, room_name in enumerate(rooms)])
    await send_group_msg(ws, room, f"🏠 الغرف التي يوجد بها @{target_user}:\n{rooms_list}")
    return True

async def list_room_users(ws, room, requester):
    """
    عرض مستخدمي غرفة محددة
    """
    users = await get_room_users(ws, room)
    if not users:
        await send_group_msg(ws, room, "⚠️ لا يوجد مستخدمين في هذه الغرفة حالياً")
        return False
    
    # تقسيم القائمة إلى مجموعات من 10 مستخدمين
    chunks = [users[i:i+10] for i in range(0, len(users), 10)]
    
    for i, chunk in enumerate(chunks):
        users_list = "\n".join([f"🔹 {j+1}. @{user}" for j, user in enumerate(chunk)])
        await send_group_msg(ws, room, f"👥 قائمة المستخدمين في الغرفة (المجموعة {i+1}/{len(chunks)}):\n{users_list}")
        await asyncio.sleep(1)  # تأخير بين كل مجموعة
    
    return True

# دوال الرد التلقائي
async def toggle_auto_reply(ws, room, requester, enable):
    """
    تفعيل/تعطيل الرد التلقائي
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية تعديل هذا الإعداد")
        return False
    
    await set_room_setting(room, "auto_reply", enable)
    status = "مفعّل" if enable else "معطّل"
    await send_group_msg(ws, room, f"⚙️ تم {status} نظام الرد التلقائي بواسطة @{requester}")
    return True

async def add_auto_reply(ws, room, requester, trigger, response):
    """
    إضافة رد تلقائي جديد
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية إضافة ردود تلقائية")
        return False
    
    if len(trigger) > 50 or len(response) > 200:
        await send_group_msg(ws, room, "⚠️ نص الزناد يجب أن يكون أقل من 50 حرف والرد أقل من 200 حرف")
        return False
    
    await add_auto_reply_to_db(room, trigger, response)
    await send_group_msg(ws, room, f"✅ تم إضافة رد تلقائي جديد بنجاح بواسطة @{requester}")
    return True

async def remove_auto_reply(ws, room, requester, trigger):
    """
    حذف رد تلقائي
    """
    if not await is_user_master(requester, room):
        await send_group_msg(ws, room, f"⚠️ {requester} ليس لديك صلاحية حذف ردود تلقائية")
        return False
    
    if await delete_auto_reply_from_db(room, trigger):
        await send_group_msg(ws, room, f"✅ تم حذف الرد التلقائي بنجاح بواسطة @{requester}")
        return True
    else:
        await send_group_msg(ws, room, f"⚠️ لا يوجد رد تلقائي بهذا الزناد")
        return False

# دوال مساعدة
async def is_user_master(username, room):
    """
    التحقق إذا كان المستخدم ماستر في الغرفة
    """
    masters = await get_room_masters(room)
    return username in masters

async def can_change_role(requester, target_role, room):
    """
    التحقق إذا كان المستخدم يمكنه تغيير الرتبة
    """
    # الماستر يمكنه تغيير أي رتبة
    if await is_user_master(requester, room):
        return True
    
    # الأدمن يمكنه تغيير الرتب إلى عضو أو مستخدم عادي فقط
    if await is_user_admin(requester, room) and target_role in [TARGET_ROLE_MEMBER, TARGET_ROLE_USER]:
        return True
    
    return False




async def save_ban_reason(username, reason):
    """
    حفظ سبب الحظر
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    pass

async def get_ban_reason(username):
    """
    الحصول على سبب الحظر
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return ""

async def set_room_setting(room, setting, value):
    """
    تعيين إعدادات الغرفة
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    pass

async def get_user_profile(username):
    """
    الحصول على معلومات المستخدم
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return {}

async def get_recent_visitors(room):
    """
    الحصول على آخر الزوار
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return []

async def get_user_rooms(username):
    """
    الحصول على الغرف التي يوجد بها المستخدم
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return []

async def get_room_users(ws, room):
    """
    الحصول على مستخدمي الغرفة
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return []

async def add_auto_reply_to_db(room, trigger, response):
    """
    إضافة رد تلقائي إلى قاعدة البيانات
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    pass

async def delete_auto_reply_from_db(room, trigger):
    """
    حذف رد تلقائي من قاعدة البيانات
    """
    # هذه دالة وهمية، يجب استبدالها بالدالة الحقيقية
    return True

async def handle_master_commands(ws, data):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # إضافة ماستر
    if msg.startswith("+mas@"):
        target_user = msg.split("@")[1].strip()
        await add_master_user(ws, room, frm, target_user)
    
    # إزالة ماستر
    elif msg.startswith("-mas@"):
        target_user = msg.split("@")[1].strip()
        await remove_master_user(ws, room, frm, target_user)
    
    # عرض قائمة الماستر
    elif msg == "l@mas":
        await list_masters(ws, room)
    
    # طرد مستخدم
    elif msg.startswith("+k "):
        target_user = msg.split(" ")[1].strip()
        await kick_user(ws, room, frm, target_user)
    
    # حظر مستخدم
    elif msg.startswith("+b "):
        parts = msg.split(" ")
        target_user = parts[1].strip()
        reason = " ".join(parts[2:]) if len(parts) > 2 else ""
        await ban_user(ws, room, frm, target_user, reason)
    
    # التحقق من سبب الحظر
    elif msg.startswith("reason@"):
        target_user = msg.split("@")[1].strip()
        await check_ban_reason(ws, room, frm, target_user)
    
    # تفعيل/تعطيل العضوية التلقائية
    elif msg == "am@1":
        await toggle_auto_member(ws, room, frm, True)
    elif msg == "am@0":
        await toggle_auto_member(ws, room, frm, False)
    
    # تفعيل/تعطيل الحظر التلقائي
    elif msg == "ab@1":
        await toggle_auto_ban(ws, room, frm, True)
    elif msg == "ab@0":
        await toggle_auto_ban(ws, room, frm, False)
    
    # تفعيل/تعطيل رسالة الترحيب
    elif msg == "wc@1":
        await toggle_welcome_message(ws, room, frm, True)
    elif msg == "wc@0":
        await toggle_welcome_message(ws, room, frm, False)
    
    # عرض رسالة الترحيب الحالية
    elif msg == "l@wc":
        await list_welcome_message(ws, room)
    
    # تعيين رسالة ترحيب مخصصة
    elif msg.startswith("+wc@"):
        message = msg.split("@", 1)[1].strip()
        await set_welcome_message(ws, room, frm, message)
    
    # تفعيل/تعطيل لعبة السبين
    elif msg == "spin@1":
        await toggle_spin_game(ws, room, frm, True)
    elif msg == "spin@0":
        await toggle_spin_game(ws, room, frm, False)
    
    # التحقق من بروفايل مستخدم
    elif msg.startswith("pf@"):
        target_user = msg.split("@")[1].strip()
        await check_user_profile(ws, room, frm, target_user)
    
    # عرض آخر الزوار
    elif msg == ".rec":
        await show_recent_visitors(ws, room, frm)
    
    # التحقق من غرف المستخدم
    elif msg.startswith("c@"):
        target_user = msg.split("@")[1].strip()
        await check_user_rooms(ws, room, frm, target_user)
    
    # عرض مستخدمي غرفة محددة
    elif msg.startswith("u@"):
        target_room = msg.split("@")[1].strip()
        await list_room_users(ws, target_room, frm)
    
    # تفعيل/تعطيل الرد التلقائي
    elif msg == "arp@1":
        await toggle_auto_reply(ws, room, frm, True)
    elif msg == "arp@0":
        await toggle_auto_reply(ws, room, frm, False)
    
    # إضافة رد تلقائي
    elif msg.startswith("+arp@"):
        parts = msg.split("@", 2)
        if len(parts) == 3:
            trigger = parts[1].strip()
            response = parts[2].strip()
            await add_auto_reply(ws, room, frm, trigger, response)
    
    # حذف رد تلقائي
    elif msg.startswith("-arp@"):
        trigger = msg.split("@")[1].strip()
        await remove_auto_reply(ws, room, frm, trigger)

async def fetch_user_profile(ws, target_username, room):
    """إرسال طلب الحصول على بروفايل المستخدم"""
    try:
        jsonbody = {
            HANDLER: HANDLER_PROFILE_OTHER,
            "id": gen_random_str(20),
            "type": target_username
        }
        
        # تخزين الغرفة الحالية في متغير عام أو خاص
        global current_profile_request_room
        current_profile_request_room = room
        
        await ws.send(json.dumps(jsonbody, ensure_ascii=False))
        print(f"📤 تم إرسال طلب بروفايل لـ @{target_username}")
        return True
    except Exception as e:
        print(f"❌ خطأ في إرسال طلب البروفايل: {str(e)}")
        return False

# متغير لتخزين آخر غرفة تم طلب البروفايل منها
current_profile_request_room = ""

async def send_profile_image(ws, room, photo_url, username):
    """إرسال صورة البروفايل"""
    try:
        if photo_url and photo_url.strip() and photo_url.lower() != "null" and photo_url != "":
            image_message = {
                HANDLER: HANDLER_ROOM_MESSAGE,
                "id": gen_random_str(20),
                "room": room,
                "type": MSG_TYPE_IMG,
                "url": photo_url.strip(),
                "body": f"📸 صورة بروفايل @{username}",
                "length": ""
            }
            
            await ws.send(json.dumps(image_message, ensure_ascii=False))
            print(f"📸 تم إرسال صورة بروفايل @{username}")
            return True
        else:
            await send_group_msg(ws, room, f"⚠️ @{username} لا يملك صورة بروفايل")
            return False
            
    except Exception as e:
        print(f"❌ خطأ في إرسال صورة البروفايل: {str(e)}")
        await send_group_msg(ws, room, f"❌ حدث خطأ في عرض صورة بروفايل @{username}")
        return False

async def format_profile_message(data, username):
    """تنسيق رسالة البروفايل بطريقة جميلة"""
    try:
        # استخراج البيانات من الرد
        views = data.get('views', '0')
        userId = data.get('user_id', 'غير معروف')
        gender = data.get('gender', '0')
        statusMsg = data.get("status", "لا يوجد وصف")
        friendsCount = data.get("roster_count", "0")
        regDate = data.get("reg_date", "غير معروف")
        merchant = data.get("is_merchant", "0")
        agent = data.get("is_agent", "0")
        country = data.get("country", "غير معروف")
        photo = data.get("photo_url", "")
        sent_gifts = data.get('sent_gifts', '0')
        received_gifts = data.get('received_gifts', '0')
        
        # تنظيف القيم
        photo = photo.strip() if photo else ""
        statusMsg = statusMsg.strip() if statusMsg else "لا يوجد وصف"
        
        # تحويل الجنس
        if gender == "1":
            genderStr = "👨 ذكر"
        elif gender == "2":
            genderStr = "👩 أنثى"
        else:
            genderStr = "❓ غير محدد"
        
        # تحويل المارشنت
        if merchant == "0":
            merchantStr = "غير مفعل 🚫"
        elif merchant == "1":
            merchantStr = "مفعل ✅"
        else:
            merchantStr = "غير معروف"
        
        # تحويل الوكالة
        if agent == "0":
            agentStr = "لا يوجد 🚫"
        elif agent == "1":
            agentStr = "يوجد ✅"
        else:
            agentStr = "غير معروف"
        
        # تنسيق تاريخ الإنشاء
        if regDate != "غير معروف":
            try:
                # تحويل التاريخ إلى صيغة جميلة
                date_obj = datetime.strptime(regDate, "%Y-%m-%d")
                formatted_date = date_obj.strftime("%d/%m/%Y")
                
                # حساب المدة منذ الإنشاء
                today = datetime.now()
                days_diff = (today - date_obj).days
                
                if days_diff == 0:
                    age_text = " (تم الإنشاء اليوم)"
                elif days_diff == 1:
                    age_text = " (منذ يوم واحد)"
                elif days_diff < 30:
                    age_text = f" (منذ {days_diff} يوم)"
                elif days_diff < 365:
                    months = days_diff // 30
                    age_text = f" (منذ {months} شهر)"
                else:
                    years = days_diff // 365
                    months = (days_diff % 365) // 30
                    if months > 0:
                        age_text = f" (منذ {years} سنة و{months} شهر)"
                    else:
                        age_text = f" (منذ {years} سنة)"
                
                regDate = f"{formatted_date}{age_text}"
            except:
                pass
        
        # تحويل الأرقام
        try:
            views_str = f"{int(views):,}" if views.isdigit() else views
        except:
            views_str = views
            
        try:
            friends_str = f"{int(friendsCount):,}" if friendsCount.isdigit() else friendsCount
        except:
            friends_str = friendsCount
            
        try:
            sent_str = f"{int(sent_gifts):,}" if sent_gifts.isdigit() else sent_gifts
        except:
            sent_str = sent_gifts
            
        try:
            received_str = f"{int(received_gifts):,}" if received_gifts.isdigit() else received_gifts
        except:
            received_str = received_gifts
        
        # بناء رسالة البروفايل بشكل جميل
        profile_msg = f"""
📁 **ملف تعريف @{username}**

━━━━━━━━━━━━━━━━━━━━
👤 **المعلومات الأساسية**
├─ 🆔 **الرقم التعريفي:** `{userId}`
├─ {genderStr}
├─ 🌍 **البلد:** {country}
└─ 💬 **الوصف:** {statusMsg}

🤝 **العلاقات**
├─ 👥 **عدد الأصدقاء:** {friends_str}
├─ 🎁 **الهدايا المرسلة:** {sent_str}
└─ 🎁 **الهدياء المستقبلة:** {received_str}

📊 **الإحصائيات**
├─ 👁️ **عدد المشاهدات:** {views_str}
├─ 🏪 **المارشنت:** {merchantStr}
└─ 🏢 **الوكالة:** {agentStr}

📅 **معلومات الحساب**
└─ 📆 **تاريخ الإنشاء:** {regDate}

━━━━━━━━━━━━━━━━━━━━
💡 **تم جلب المعلومات مباشرة من سيرفر chatp.net**
        """
        
        return profile_msg, photo
        
    except Exception as e:
        print(f"❌ خطأ في تنسيق رسالة البروفايل: {str(e)}")
        return f"❌ حدث خطأ في عرض بروفايل @{username}", ""

async def handle_profile_request_command(ws, data, bot_username, is_silent):
    """معالجة أمر طلب البروفايل p@username"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # التحقق من صلاحيات الماستر
    if not await is_room_master(frm, bot_username, room):
        print(f"⛔ [{bot_username}] {frm} ليس لديه صلاحيات الماستر")
        await send_group_msg(ws, room, f"⚠️ @{frm} ليس لديك صلاحية عرض بروفايل الآخرين")
        return
    
    
    # أمر عرض البروفايل p@username
    if msg.startswith("p@"):
        try:
            target_user = msg.split("@")[1].strip()
            
            # التحقق من أن الاسم ليس فارغاً
            if not target_user:
                await send_group_msg(ws, room, "⚠️ يرجى كتابة اسم المستخدم بعد p@")
                return
            
            # تنظيف اسم المستخدم
            target_user = target_user.replace("@", "").strip()
            
            print(f"📋 [{bot_username}] {frm} يطلب بروفايل @{target_user}")
            
            # إرسال إشعار بالبدء
            loading_msg = f"""
⏳ **جاري جلب معلومات @{target_user}**
━━━━━━━━━━━━━━━━━━━━
🔍 جاري الاتصال بسيرفر chatp.net...
📡 الانتظار لمدة 5-10 ثواني
━━━━━━━━━━━━━━━━━━━━
            """
            await send_group_msg(ws, room, loading_msg)
            
            # طلب البروفايل من السيرفر
            success = await fetch_user_profile(ws, target_user, room)
            
            if not success:
                await send_group_msg(ws, room, f"❌ تعذر إرسال طلب بروفايل @{target_user}")
            else:
                # تخزين معلومات الطلب
                profile_request_info = {
                    "requester": frm,
                    "target": target_user,
                    "room": room,
                    "bot": bot_username,
                    "timestamp": time.time()
                }
                await save_profile_request_info(profile_request_info)
                
        except Exception as e:
            error_msg = f"⚠️ خطأ في طلب البروفايل: {str(e)}"
            await send_group_msg(ws, room, error_msg)
            print(f"❌ [{bot_username}] {error_msg}")

async def handle_profile_response(ws, data, bot_username):
    """معالجة رد سيرفر chatp.net على طلب البروفايل"""
    try:
        handler = data.get(HANDLER, '')
        
        if handler == HANDLER_PROFILE_OTHER:
            print("📥 تم استلام رد بروفايل من السيرفر")
            
            # استخراج اسم المستخدم
            username = data.get("type", "مستخدم")
            
            # تنظيف اسم المستخدم
            username = username.strip()
            
            # استخدام الغرفة المخزنة أو البحث عنها
            room = current_profile_request_room
            
            if not room:
                # محاولة الحصول على الغرفة من سجل الطلبات
                room = await get_room_for_profile_request(username)
            
            if not room:
                print(f"❌ لا توجد غرفة معروفة لبروفايل @{username}")
                return
            
            print(f"📋 عرض بروفايل @{username} في غرفة {room}")
            
            # تنسيق الرسالة
            profile_msg, photo_url = await format_profile_message(data, username)


# بعد السطر: profile_msg, photo_url = await format_profile_message(data, username)
# أضف هذا الكود:

# التحقق من الحماية
            if room in PROTECTION_SETTINGS and PROTECTION_SETTINGS[room].get('enabled', False):
                settings = PROTECTION_SETTINGS[room]
                
                # الحصول على معلومات الماستر
                bot_info = SUB_BOTS.get(bot_username, {})
                room_info = bot_info.get('rooms', {}).get(room, {})
                master_user = room_info.get('master')
                
                if master_user:
                    # استخراج تاريخ التسجيل
                    reg_date_str = data.get("reg_date", "")
                    has_photo = bool(photo_url and photo_url.strip() and photo_url.lower() != "null")
                    
                    # حساب عمر الحساب بالأيام
                    days_old = 999  # قيمة افتراضية كبيرة
                    reason = ""
                    should_ban = False
                    
                    try:
                        if reg_date_str and reg_date_str != "غير معروف":
                            reg_date = datetime.strptime(reg_date_str, "%Y-%m-%d")
                            today = datetime.now()
                            days_old = (today - reg_date).days
                    except:
                        pass
                    
                    # التحقق من عمر الحساب
                    min_days = settings.get('min_days', 0)
                    if min_days > 0 and days_old < min_days:
                        should_ban = True
                        reason = f"حساب جديد (عمره {days_old} يوم - الحد الأدنى {min_days} يوم)"
                    
                    # التحقق من وجود صورة
                    if not should_ban and settings.get('block_no_photo', False) and not has_photo:
                        should_ban = True
                        reason = "حساب بدون صورة بروفايل"
                    
                    # تنفيذ الحظر إذا لزم الأمر
                    if should_ban:
                        print(f"🚫 حماية: سيتم حظر @{username} في {room} بسبب: {reason}")
                        
                        # تنفيذ الحظر
                        await only_baned(ws, room, username)
                        
                        # إرسال إشعار في الغرفة
                        ban_msg = f"""
            🛡️━━━━━━━━━━━━━━━━━━━━🛡️
               *نظام الحماية التلقائي* ⚔️
            ━━━━━━━━━━━━━━━━━━━━
               🚫 تم حظر @{username}
               
               ⚠️ السبب: {reason}
               
               📋 القواعد:
               ├─ عمر الحساب: {min_days}+ يوم مطلوب
               ├─ صورة شخصية: {'مطلوبة' if settings.get('block_no_photo') else 'اختيارية'}
               └─ تم التفعيل بواسطة: @{master_user}
            ━━━━━━━━━━━━━━━━━━━━
                        """
                        await send_group_msg(ws, room, ban_msg)
                        
                        # تسجيل الإجراء
            #            log_protection_action(room, username, reason, master_user)
            


            if profile_msg:
                # 1. إرسال الصورة أولاً إذا كانت موجودة
                photo_sent = False
                if photo_url and photo_url.strip() and photo_url.lower() != "null":
                    photo_sent = await send_profile_image(ws, room, photo_url, username)
                    if photo_sent:
                        await asyncio.sleep(1)  # انتظار 1 ثانية بين الصورة والنص
                
                # 2. إرسال معلومات البروفايل
                await send_group_msg(ws, room, profile_msg)
                
                # 3. تسجيل العملية
                await log_profile_fetch(username, room, bot_username, photo_sent)
                
                # 4. حفظ في التخزين المؤقت
                await save_profile_to_cache(data)
                
                print(f"✅ تم عرض بروفايل @{username} بنجاح في غرفة {room}")
            else:
                await send_group_msg(ws, room, f"❌ تعذر عرض بروفايل @{username}")
                
    except KeyError as e:
        print(f"❌ بيانات بروفايل ناقصة: {str(e)}")
        if room:
            await send_group_msg(ws, room, "❌ البيانات المستلمة ناقصة، تعذر عرض البروفايل")
    except Exception as e:
        print(f"❌ خطأ في معالجة رد البروفايل: {str(e)}")
    #    if room:
      #      await send_group_msg(ws, room, f"❌ حدث خطأ في معالجة بروفايل: {str(e)}")

async def get_room_for_profile_request(username):
    """الحصول على الغرفة من سجل الطلبات"""
    try:
        request_file = "profile_requests.json"
        
        if os.path.exists(request_file):
            with open(request_file, 'r', encoding='utf-8') as f:
                requests = json.load(f)
            
            # البحث عن آخر طلب لهذا المستخدم
            for req in reversed(requests):
                if req.get("target") == username:
                    return req.get("room", "")
    except Exception as e:
        print(f"❌ خطأ في قراءة سجل الطلبات: {e}")
    
    return ""

async def save_profile_request_info(request_info):
    """حفظ معلومات طلب البروفايل"""
    try:
        request_file = "profile_requests.json"
        requests = []
        
        if os.path.exists(request_file):
            with open(request_file, 'r', encoding='utf-8') as f:
                requests = json.load(f)
        
        requests.append(request_info)
        
        # حفظ آخر 50 طلب فقط
        if len(requests) > 50:
            requests = requests[-50:]
        
        with open(request_file, 'w', encoding='utf-8') as f:
            json.dump(requests, f, ensure_ascii=False, indent=2)
        
        print(f"📝 تم حفظ طلب بروفايل لـ @{request_info['target']}")
    except Exception as e:
        print(f"❌ خطأ في حفظ طلب البروفايل: {e}")

async def log_profile_fetch(username, room, bot_username, photo_sent):
    """تسجيل عملية جلب البروفايل"""
    try:
        log_file = "profile_fetches_log.json"
        log_data = []
        
        if os.path.exists(log_file):
            with open(log_file, 'r', encoding='utf-8') as f:
                log_data = json.load(f)
        
        log_entry = {
            "username": username,
            "room": room,
            "bot": bot_username,
            "photo_sent": photo_sent,
            "timestamp": datetime.now().isoformat()
        }
        
        log_data.append(log_entry)
        
        # حفظ آخر 500 سجل فقط
        if len(log_data) > 500:
            log_data = log_data[-500:]
        
        with open(log_file, 'w', encoding='utf-8') as f:
            json.dump(log_data, f, ensure_ascii=False, indent=2)
        
        print(f"📝 تم تسجيل جلب بروفايل @{username}")
    except Exception as e:
        print(f"❌ خطأ في تسجيل جلب البروفايل: {e}")

async def save_profile_to_cache(profile_data):
    """حفظ البروفايل في ذاكرة التخزين المؤقت"""
    try:
        cache_file = "profile_cache.json"
        cache = {}
        
        if os.path.exists(cache_file):
            with open(cache_file, 'r', encoding='utf-8') as f:
                cache = json.load(f)
        
        username = profile_data.get("type", "unknown")
        cache[username] = {
            "data": profile_data,
            "timestamp": datetime.now().isoformat()
        }
        
        # حفظ آخر 100 بروفايل فقط
        if len(cache) > 100:
            # حذف الأقدم
            sorted_cache = sorted(cache.items(), key=lambda x: x[1]["timestamp"])
            for key in dict(sorted_cache[:len(cache)-100]):
                del cache[key]
        
        with open(cache_file, 'w', encoding='utf-8') as f:
            json.dump(cache, f, ensure_ascii=False, indent=2)
            
        print(f"💾 تم حفظ بروفايل @{username} في التخزين المؤقت")
        
    except Exception as e:
        print(f"❌ خطأ في حفظ التخزين المؤقت: {e}")


# إضافة في قسم الثوابت
BOT_PROTECTION_SETTINGS = {
    'max_messages_per_minute': 5,  # أقصى 5 رسائل في الدقيقة
    'cooldown_between_messages': 2,  # 2 ثانية بين كل رسالة
    'random_delay_range': (1, 3),  # تأخير عشوائي بين 1-3 ثواني
    'auto_disconnect_hours': 6,  # إعادة اتصال كل 6 ساعات
    'message_burst_limit': 3,  # أقصى 3 رسائل متتالية
    'burst_cooldown': 10,  # 10 ثواني بعد كل burst
}

# إضافة متغيرات التتبع
async def delete_sub_bot(bot_username):
    """حذف بوت فرعي وإغلاق اتصاله بشكل نهائي"""
    try:
        # 1. ضع علامة على البوت بأنه محذوف لمنع إعادة الاتصال
        if bot_username in SUB_BOTS:
            SUB_BOTS[bot_username]['is_deleted'] = True
            save_bots_data()  # حفظ التغيير فوراً

        # 2. إغلاق الاتصال إذا كان نشطاً
        if bot_username in BOT_WS:
            ws = BOT_WS[bot_username]
            try:
                await ws.close()
                print(f"🔌 تم إغلاق اتصال البوت: {bot_username}")
            except Exception as e:
                print(f"⚠️ خطأ أثناء إغلاق اتصال {bot_username}: {e}")
            finally:
                # حتى لو فشل الإغلاق، نحذفه من القاموس
                if bot_username in BOT_WS:
                    del BOT_WS[bot_username]

        # 3. إزالة البوت من بيانات البوتات الفرعية نهائياً
        if bot_username in SUB_BOTS:
            del SUB_BOTS[bot_username]
            save_bots_data()  # حفظ بعد الحذف النهائي

        print(f"✅ تم حذف البوت الفرعي نهائياً: {bot_username}")
        return True
    except Exception as e:
        print(f"❌ خطأ في حذف البوت {bot_username}: {e}")
        return False


def cleanup_old_counters():
    """تنظيف العدادات القديمة"""
    current_time = time.time()
    bots_to_remove = []
    
    for bot_username, rooms in list(MESSAGE_COUNTERS.items()):
        rooms_to_remove = []
        for room, counter in rooms.items():
            if current_time - counter["last_reset"] > 300:  # 5 دقائق
                rooms_to_remove.append(room)
        
        for room in rooms_to_remove:
            del MESSAGE_COUNTERS[bot_username][room]
        
        if not MESSAGE_COUNTERS[bot_username]:
            bots_to_remove.append(bot_username)
    
    for bot_username in bots_to_remove:
        del MESSAGE_COUNTERS[bot_username]


async def monitor_and_restart_stopped_bots():
    """
    مراقبة وإعادة تشغيل البوتات المتوقفة
    """
    while True:
        try:
            await asyncio.sleep(30)  # فحص كل 30 ثانية
            
            for bot_username, bot_data in list(SUB_BOTS.items()):
                # التحقق من البوت غير المتصل
                if bot_username not in BOT_WS:
                    # فحص آخر نشاط
                    last_active = bot_data.get('last_active', 0)
                    current_time = time.time()
                    
                    # إذا توقف لأكثر من دقيقتين
                    if current_time - last_active > 120:
                        print(f"⚠️ [{bot_username}] غير متصل، محاولة إعادة التشغيل...")
                        
                        # الحصول على أول غرفة
                        rooms = list(bot_data['rooms'].keys())
                        if rooms:
                            initial_room = rooms[0]
                            is_silent = bot_data.get('silent', False)
                            
                            # تشغيل البوت
                            asyncio.create_task(
                                run_sub_bot(bot_username, bot_data['password'], initial_room, is_silent)
                            )
                            
                            # تأخير بين إعادة التشغيل
                            await asyncio.sleep(5)
        
        except Exception as e:
            print(f"❌ خطأ في مراقبة البوتات: {str(e)}")
            await asyncio.sleep(60)


# ============== ENHANCED CONNECTION SYSTEM ==============

class BotConnectionManager:
    """مدير اتصال البوتات المتطور"""
    
    def __init__(self):
        self.active_connections = {}
        self.connection_stats = {}
        self.health_monitor = {}
        self.last_reconnect_time = {}
    
    def calculate_wait_time(self, attempt):
        """حساب وقت الانتظار باستخدام معادلة أسيّة"""
        if attempt == 0:
            return 0
        wait_time = BOT_CONNECTION_SETTINGS['auto_reconnect_delay'] * (1.5 ** (attempt - 1))
        return min(wait_time, BOT_CONNECTION_SETTINGS['max_auto_reconnect_delay'])
    
    async def create_advanced_connection(self):
        """إنشاء اتصال متقدم"""
        try:
            ws = await websockets.connect(
                MKATLCHATP,
                ping_interval=BOT_CONNECTION_SETTINGS['ping_interval'],
                ping_timeout=BOT_CONNECTION_SETTINGS['ping_timeout'],
                close_timeout=20,
                max_size=2**21,  # 2MB
                open_timeout=30,
                compression=None
            )
            return ws
        except Exception as e:
            print(f"❌ Connection error: {str(e)}")
            return None
    
    def record_connection_stat(self, username, stat_type, value):
        """تسجيل إحصاءات الاتصال"""
        if username not in self.connection_stats:
            self.connection_stats[username] = {}
        
        self.connection_stats[username][stat_type] = {
            'value': value,
            'timestamp': time.time()
        }
    
    async def manage_active_connection(self, username, connection):
        """إدارة الاتصال النشط"""
        self.active_connections[username] = {
            'ws': connection,
            'connected_at': time.time(),
            'last_ping': time.time(),
            'message_count': 0,
            'status': 'connected'
        }
        
        # بدء مراقبة الصحة
        asyncio.create_task(self.monitor_connection_health(username))
    
    async def monitor_connection_health(self, username):
        """مراقبة صحة الاتصال"""
        while username in self.active_connections:
            try:
                connection = self.active_connections[username]
                
                # فحص البينغ كل 25 ثانية
                current_time = time.time()
                if current_time - connection['last_ping'] > 25:
                    try:
                        await connection['ws'].ping()
                        connection['last_ping'] = current_time
                    except:
                        print(f"💔 [{username}] Ping failed")
                        break
                
                await asyncio.sleep(10)
                
            except Exception as e:
                print(f"⚠️ [{username}] Health monitor error: {str(e)}")
                break

class LoadBalancer:
    """موزع تحميل للبوتات"""
    
    def __init__(self):
        self.bot_loads = {}
        self.room_distribution = {}
        self.message_queues = {}
        self.last_message_time = {}
    
    def is_bot_overloaded(self, bot_username):
        """التحقق من تحميل البوت الزائد"""
        if bot_username not in self.bot_loads:
            self.bot_loads[bot_username] = {
                'message_count': 0,
                'last_reset': time.time(),
                'is_overloaded': False
            }
        
        current_time = time.time()
        load_data = self.bot_loads[bot_username]
        
        # إعادة التعيين كل دقيقة
        if current_time - load_data['last_reset'] > 60:
            load_data['message_count'] = 0
            load_data['last_reset'] = current_time
            load_data['is_overloaded'] = False
        
        # زيادة العداد
        load_data['message_count'] += 1
        
        # التحقق من التحميل الزائد
        if load_data['message_count'] > BOT_PROTECTION_SETTINGS['max_messages_per_minute']:
            load_data['is_overloaded'] = True
            return True
        
        return False
    
    async def distribute_message(self, ws, room, message, bot_username):
        """توزيع الرسائل بشكل متوازن"""
        try:
            # التحقق من تحميل البوت
            if self.is_bot_overloaded(bot_username):
                await asyncio.sleep(random.uniform(0.5, 1.5))
            
            # التحقق من وقت آخر رسالة
            current_time = time.time()
            if bot_username in self.last_message_time:
                time_diff = current_time - self.last_message_time[bot_username]
                if time_diff < BOT_PROTECTION_SETTINGS['cooldown_between_messages']:
                    await asyncio.sleep(BOT_PROTECTION_SETTINGS['cooldown_between_messages'] - time_diff)
            
            # إرسال الرسالة
            await send_group_msg(ws, room, message)
            
            # تحديث وقت آخر رسالة
            self.last_message_time[bot_username] = time.time()
            
            # تحديث الإحصاءات
            self.update_bot_load(bot_username)
            
        except Exception as e:
            print(f"❌ [{bot_username}] Message distribution error: {str(e)}")
    
    def update_bot_load(self, bot_username):
        """تحديث تحميل البوت"""
        if bot_username not in self.bot_loads:
            self.bot_loads[bot_username] = {
                'message_count': 0,
                'last_reset': time.time(),
                'is_overloaded': False
            }
        
        self.bot_loads[bot_username]['message_count'] += 1

class HealthMonitor:
    """مراقب صحة البوتات المتقدم"""
    
    def __init__(self):
        self.bot_health = {}
        self.performance_metrics = {}
    
    async def monitor_bot_health(self, bot_username, ws):
        """مراقبة صحة البوت باستمرار"""
        while True:
            try:
                # فحص الاتصال
                is_alive = await self.check_bot_alive(ws)
                
                # تسجيل البيانات
                self.bot_health[bot_username] = {
                    'timestamp': time.time(),
                    'alive': is_alive,
                    'last_check': datetime.now().isoformat(),
                    'status': 'healthy' if is_alive else 'unhealthy'
                }
                
                # التحقق من العتبات
                await self.check_thresholds(bot_username)
                
                # تنظيف البيانات القديمة
                self.clean_old_metrics()
                
                await asyncio.sleep(30)
                
            except Exception as e:
                print(f"❌ Health monitoring error for {bot_username}: {str(e)}")
                await asyncio.sleep(60)
    
    async def check_bot_alive(self, ws):
        """التحقق من حياة البوت"""
        try:
            # محاولة البينغ
            await ws.ping()
            return True
        except:
            return False
    
    async def check_thresholds(self, bot_username):
        """التحقق من تجاوز العتبات"""
        # يمكنك إضافة تحقق العتبات هنا
        pass
    
    def clean_old_metrics(self):
        """تنظيف البيانات القديمة"""
        current_time = time.time()
        bots_to_remove = []
        
        for bot, data in self.bot_health.items():
            if current_time - data['timestamp'] > 3600:  # ساعة واحدة
                bots_to_remove.append(bot)
        
        for bot in bots_to_remove:
            del self.bot_health[bot]


# إنشاء نسخة عالمية من المديرين
connection_manager = BotConnectionManager()
load_balancer = LoadBalancer()
health_monitor = HealthMonitor()
#logger = EnhancedLogger()



async def verify_all_connections():
    """التحقق من صحة جميع الاتصالات"""
    while True:
        await asyncio.sleep(60)
        
        for bot_username in list(conn_manager.bot_connections.keys()):
            if bot_username not in SUB_BOTS:
                print(f"⚠️ [{bot_username}] موجود في الاتصالات لكن ليس في البيانات - يتم الإزالة")
                await conn_manager.close_bot_connection(bot_username)
                continue
            
            ws = conn_manager.get_bot_ws(bot_username)
            if ws:
                try:
                    # محاولة ping خفيف
                    await ws.ping()
                except:
                    print(f"⚠️ [{bot_username}] ping فاشل - إعادة اتصال")
                    await conn_manager.handle_bot_disconnect(bot_username)



async def run_sub_bot(username, password, initial_room, is_silent=False):
    """
    تشغيل بوت فرعي مع اتصال منفصل تماماً
    """
    reconnect_attempts = 0
    reconnect_delay = BOT_CONNECTION_SETTINGS['auto_reconnect_delay']
    max_reconnect_delay = BOT_CONNECTION_SETTINGS['max_auto_reconnect_delay']
    
    print(f"🚀 [{username}] بدء تشغيل بوت منفصل...")
    
    while True:
        try:
            # ===== التحقق من وجود البوت =====
            if username not in SUB_BOTS or SUB_BOTS.get(username, {}).get('is_deleted', False):
                print(f"🛑 [{username}] البوت محذوف - إنهاء التشغيل")
                # إغلاق أي اتصال موجود
                await conn_manager.close_bot_connection(username)
                break  # الخروج نهائياً
            
            # ===== حساب وقت الانتظار الذكي =====
            if reconnect_attempts > 0:
                wait_time = min(reconnect_delay * (1.5 ** (reconnect_attempts - 1)), max_reconnect_delay)
                print(f"⏳ [{username}] انتظار {wait_time:.1f} ثانية قبل المحاولة {reconnect_attempts}")
                await asyncio.sleep(wait_time)
            
            # ===== إنشاء اتصال منفصل لهذا البوت فقط =====
            print(f"🔗 [{username}] محاولة الاتصال بالخادم...")
            ws = await conn_manager.create_isolated_connection(username)
            
            if not ws:
                print(f"❌ [{username}] فشل إنشاء الاتصال")
                reconnect_attempts += 1
                continue
            
            print(f"✅ [{username}] تم إنشاء اتصال منفصل بنجاح")
            
            # تحديث وقت آخر نشاط
            current_time = time.time()
            if username in SUB_BOTS:
                SUB_BOTS[username]['last_active'] = current_time
                SUB_BOTS[username]['status'] = 'connecting'
                save_bots_data()
            
            # ===== محاولة تسجيل الدخول =====
            try:
                await login(ws, username, password)
                
                # انتظار رد تسجيل الدخول
                try:
                    login_response = await asyncio.wait_for(ws.recv(), timeout=15.0)
                    data = json.loads(login_response)
                    
                    # التحقق من نجاح تسجيل الدخول
                    if data.get('type') != 'success':
                        print(f"❌ [{username}] فشل تسجيل الدخول: {data.get('message', 'خطأ غير معروف')}")
                        await conn_manager.close_bot_connection(username)
                        reconnect_attempts += 1
                        await asyncio.sleep(60)
                        continue
                    
                    print(f"✅ [{username}] تم تسجيل الدخول بنجاح")
                    reconnect_attempts = 0  # إعادة تعيين المحاولات
                    
                except asyncio.TimeoutError:
                    print(f"⏰ [{username}] مهلة تسجيل الدخول")
                    await conn_manager.close_bot_connection(username)
                    reconnect_attempts += 1
                    continue
                
                # ===== تحديث البروفايل =====
                try:
                    master_username = MASTER_ACCOUNT
                    
                    # البحث عن الماستر
                    if username in SUB_BOTS and initial_room in SUB_BOTS[username].get('rooms', {}):
                        master_username = SUB_BOTS[username]['rooms'][initial_room].get('master', MASTER_ACCOUNT)
                    
                    if not master_username and username in ROOM_MASTERS and initial_room in ROOM_MASTERS.get(username, {}):
                        if ROOM_MASTERS[username][initial_room]:
                            master_username = ROOM_MASTERS[username][initial_room][0]
                    
                    profile_html = generate_bot_profile(username, is_silent, initial_room, master_username)
                    await update_profile(ws, profile_html)
                    print(f"📝 [{username}] تم تحديث البروفايل")
                    
                except Exception as profile_error:
                    print(f"⚠️ [{username}] خطأ في تحديث البروفايل: {str(profile_error)}")
                
                # ===== الانضمام للغرفة =====
                try:
                    await join_group(ws, initial_room)
                    print(f"🏠 [{username}] انضم للغرفة: {initial_room}")
                    
                    # تحديث قائمة غرف البوت
                    if username in conn_manager.bot_connections:
                        if initial_room not in conn_manager.bot_connections[username]['rooms']:
                            conn_manager.bot_connections[username]['rooms'].append(initial_room)
                    
                except Exception as join_error:
                    print(f"⚠️ [{username}] خطأ في الانضمام للغرفة: {str(join_error)}")
                
                # ===== تحديث حالة البوت =====
                if username in SUB_BOTS:
                    SUB_BOTS[username]['status'] = 'connected'
                    SUB_BOTS[username]['last_active'] = time.time()
                    save_bots_data()
                
                # ===== بدء مراقبة صحة هذا البوت بشكل منفصل =====
                await conn_manager.process_bot_messages_isolated(username, ws, is_silent)
                
                # ===== الحلقة الرئيسية لمعالجة رسائل هذا البوت فقط =====
                bot_rooms = [initial_room]
                last_ping = time.time()
                
                while True:
                    try:
                        # التحقق من وجود البوت أولاً
                        if username not in SUB_BOTS or SUB_BOTS.get(username, {}).get('is_deleted', False):
                            print(f"🛑 [{username}] تم حذف البوت أثناء التشغيل")
                            await conn_manager.close_bot_connection(username)
                            return
                        
                        # إرسال ping كل 25 ثانية
                        current_time = time.time()
                        if current_time - last_ping > 25:
                            try:
                                await ws.ping()
                                last_ping = current_time
                                # تحديث آخر نشاط
                                if username in conn_manager.bot_connections:
                                    conn_manager.bot_connections[username]['last_activity'] = current_time
                            except Exception as e:
                                print(f"⚠️ [{username}] فشل ping: {str(e)}")
                                break
                        
                        # استقبال البيانات (كل بوت له timeout خاص به)
                        try:
                            payload = await asyncio.wait_for(ws.recv(), timeout=40)
                        except asyncio.TimeoutError:
                            # Timeout عادي - نستمر
                            continue
                        
                        data = json.loads(payload)
                        handler = data.get('handler', '')
                        
                        # تحديث آخر نشاط
                        if username in conn_manager.bot_connections:
                            conn_manager.bot_connections[username]['last_activity'] = time.time()
                        
                        # معالجة الأحداث حسب النوع
                        if handler == 'room_event':
                            await handle_room_event(ws, data, username, is_silent, bot_rooms, {})
                        
                        elif handler == 'profile_other':
                            await handle_profile_response(ws, data, username)
                        
                        # معالجة الرسائل الخاصة للبوتات الفرعية
                        elif handler == 'chat_message':
                            await handle_sub_bot_private_message(ws, data, username, is_silent)
                        
                        # معالجة أحداث الغرفة (مثل دخول/خروج المستخدمين)
                        elif handler == 'room_join' or handler == 'room_leave':
                            await handle_room_membership(ws, data, username, is_silent)
                        
                    except json.JSONDecodeError:
                        print(f"⚠️ [{username}] خطأ في فك تشفير JSON")
                        continue
                    
                    except websockets.exceptions.ConnectionClosed as e:
                        print(f"🔌 [{username}] انقطع الاتصال - الكود: {e.code}")
                        break
                    
                    except Exception as e:
                        print(f"⚡ [{username}] خطأ غير متوقع: {type(e).__name__} - {str(e)}")
                        continue
                
                # إذا وصلنا إلى هنا، فهذا يعني انقطاع الاتصال
                print(f"🔄 [{username}] فقدان الاتصال - محاولة إعادة الاتصال...")
                
            except asyncio.TimeoutError:
                print(f"⏰ [{username}] مهلة في عملية تسجيل الدخول")
                await conn_manager.close_bot_connection(username)
                reconnect_attempts += 1
                continue
                
            except Exception as auth_error:
                print(f"⚠️ [{username}] خطأ في المصادقة: {type(auth_error).__name__}")
                await conn_manager.close_bot_connection(username)
                reconnect_attempts += 1
                continue
                
        except websockets.exceptions.ConnectionClosedError as e:
            print(f"🔌 [{username}] فشل الاتصال بالخادم: {str(e)}")
            await conn_manager.close_bot_connection(username)
            reconnect_attempts += 1
            continue
            
        except Exception as e:
            print(f"💥 [{username}] خطأ رئيسي: {type(e).__name__} - {str(e)}")
            traceback.print_exc()
            await conn_manager.close_bot_connection(username)
            reconnect_attempts += 1
            continue
async def handle_room_event_with_rejoin(ws, data, username, is_silent, bot_rooms, rejoin_attempts):
    """
    معالجة أحداث الغرفة مع نظام إعادة الدخول التلقائي
    """
    event_type = data.get('type', '')
    room = data.get('room', data.get('name', ''))
    
    # إذا كان الحدث هو ترك الغرفة
    if event_type == 'user_left':
        user_left = data.get('username', '')
        
        if user_left == username and room in bot_rooms:
            print(f"🚪 [{username}] خرج من غرفة {room}")
            bot_rooms.remove(room)
            
            # محاولة إعادة الدخول تلقائياً
            if await attempt_room_rejoin(ws, username, room, rejoin_attempts):
                bot_rooms.append(room)
    
    # إذا كان الحدث هو الطرد
    elif event_type == 'role':
        if data.get('username') == username and data.get('role') == TARGET_ROLE_KICK:
            print(f"🦶 [{username}] تم طرده من غرفة {room}")
            if room in bot_rooms:
                bot_rooms.remove(room)
                
                # محاولة إعادة الدخول تلقائياً
                if await attempt_room_rejoin(ws, username, room, rejoin_attempts):
                    bot_rooms.append(room)
    
    # معالجة الرسائل النصية
    elif event_type == MSG_TYPE_TXT:
        await handle_room_messages(ws, data, username, is_silent)
    
    # معالجة أحداث أخرى
    else:
        await handle_room_event(ws, data, username, is_silent, bot_rooms, rejoin_attempts)


async def attempt_room_rejoin(ws, username, room, rejoin_attempts):
    """
    محاولة إعادة الدخول إلى الغرفة مع 5 محاولات ودقيقة بين كل محاولة
    """
    if room not in rejoin_attempts:
        rejoin_attempts[room] = 0
    
    # زيادة عدد المحاولات
    rejoin_attempts[room] += 1
    
    # إذا تجاوز الحد الأقصى للمحاولات
    if rejoin_attempts[room] > 5:
        print(f"🛑 [{username}] تجاوز الحد الأقصى (5) لمحاولات إعادة الدخول لغرفة {room}")
        return False
    
    # انتظار دقيقة بين المحاولات
    wait_time = 60  # دقيقة واحدة
    print(f"⏳ [{username}] محاولة إعادة دخول {rejoin_attempts[room]}/5 لغرفة {room} بعد {wait_time} ثانية...")
    
    try:
        # الانتظار
        await asyncio.sleep(wait_time)
        
        # محاولة إعادة الدخول
        await join_group(ws, room)
        
        # إرسال رسالة تأكيد
        print(f"✅ [{username}] نجحت محاولة إعادة الدخول {rejoin_attempts[room]}/5 لغرفة {room}")
        
        # إعادة تعيين عداد المحاولات عند النجاح
        rejoin_attempts[room] = 0
        
        # تحديث حالة البوت
        if username in SUB_BOTS:
            SUB_BOTS[username]['last_active'] = time.time()
            SUB_BOTS[username]['status'] = 'connected'
            save_bots_data()
        
        return True
        
    except Exception as e:
        print(f"❌ [{username}] فشلت محاولة إعادة الدخول {rejoin_attempts[room]}/5: {str(e)}")
        
        # إذا كانت هذه آخر محاولة
        if rejoin_attempts[room] >= 5:
            print(f"🚨 [{username}] فشلت جميع محاولات إعادة الدخول لغرفة {room}")
            
            # إرسال إشعار للماستر
            await notify_master_about_rejoin_failure(username, room)
            
            # إزالة الغرفة من قائمة الغرف النشطة
            if username in SUB_BOTS and room in SUB_BOTS[username].get('rooms', {}):
                SUB_BOTS[username]['rooms'][room]['active'] = False
                SUB_BOTS[username]['rooms'][room]['last_rejoin_failure'] = time.time()
                save_bots_data()
        
        return False


async def notify_master_about_rejoin_failure(bot_username, room):
    """
    إعلام الماستر بفشل جميع محاولات إعادة الدخول
    """
    try:
        # الحصول على معلومات البوت
        if bot_username in SUB_BOTS and room in SUB_BOTS[bot_username].get('rooms', {}):
            master_user = SUB_BOTS[bot_username]['rooms'][room].get('master', '')
            
            if master_user:
                # البحث عن اتصال البوت الرئيسي
                for ws in BOT_WS.values():
                    try:
                        await send_pvt_msg(ws, master_user, 
                            f"🚨 **إشعار هام**\n\n"
                            f"البوت @{bot_username} فشل في إعادة الدخول إلى غرفة {room}\n"
                            f"بعد 5 محاولات متتالية.\n\n"
                            f"⏰ الوقت: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}\n"
                            f"📋 الأسباب المحتملة:\n"
                            f"• البوت محظور من الغرفة\n"
                            f"• مشكلة في الاتصال بالسيرفر\n"
                            f"• الغرفة غير موجودة\n\n"
                            f"لإعادة تفعيل البوت، استخدم:\n"
                            f"`rejoin@{bot_username}@{room}`"
                        )
                        print(f"📩 تم إرسال إشعار فشل إعادة الدخول إلى {master_user}")
                        break
                    except:
                        continue
    
    except Exception as e:
        print(f"❌ خطأ في إرسال إشعار فشل إعادة الدخول: {str(e)}")


# إضافة دالة جديدة للتحكم في إعادة الدخول يدوياً
async def handle_rejoin_commands(ws, data, bot_username, is_silent):
    """
    معالجة أوامر إعادة الدخول يدوياً
    """
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # أمر إعادة الدخول (للماستر فقط)
    if msg.startswith("rejoin@") and await is_room_master(frm, bot_username, room):
        try:
            parts = msg.split("@")
            if len(parts) >= 3:
                target_bot = parts[1]
                target_room = "@".join(parts[2:])  # دعم أسماء الغرف التي تحتوي على @
                
                # التحقق إذا كان البوت موجوداً
                if target_bot in SUB_BOTS and target_room in SUB_BOTS[target_bot].get('rooms', {}):
                    
                    # التحقق من صلاحيات المستخدم
                    room_master = SUB_BOTS[target_bot]['rooms'][target_room].get('master', '')
                    
                    if frm == room_master or frm in SUB_BOTS[target_bot]['rooms'][target_room].get('additional_masters', []):
                        
                        # إعادة تفعيل الغرفة
                        SUB_BOTS[target_bot]['rooms'][target_room]['active'] = True
                        save_bots_data()
                        
                        # البحث عن اتصال البوت
                        if target_bot in BOT_WS:
                            ws_connection = BOT_WS[target_bot]
                            
                            # إعادة الدخول إلى الغرفة
                            await join_group(ws_connection, target_room)
                            
                            await send_group_msg(ws, room, 
                                f"✅ تم إعادة تفعيل البوت @{target_bot} في غرفة {target_room}\n"
                                f"⏰ الوقت: {datetime.now().strftime('%H:%M:%S')}"
                            )
                            
                            # تحديث إحصائيات
                            if target_bot not in REJOIN_STATS:
                                REJOIN_STATS[target_bot] = {}
                            if target_room not in REJOIN_STATS[target_bot]:
                                REJOIN_STATS[target_bot][target_room] = {'success': 0, 'failures': 0}
                            
                            REJOIN_STATS[target_bot][target_room]['success'] += 1
                            save_rejoin_stats()
                            
                        else:
                            await send_group_msg(ws, room, f"⚠️ البوت @{target_bot} غير متصل حالياً")
                    else:
                        await send_group_msg(ws, room, f"⚠️ ليس لديك صلاحيات للتحكم في البوت @{target_bot}")
                else:
                    await send_group_msg(ws, room, f"⚠️ البوت @{target_bot} غير موجود أو الغرفة {target_room} غير مسجلة")
                    
        except Exception as e:
            await send_group_msg(ws, room, f"❌ خطأ في معالجة الأمر: {str(e)}")
            print(f"❌ خطأ في أمر rejoin: {str(e)}")


# إضافة إحصائيات إعادة الدخول
REJOIN_STATS_FILE = "rejoin_stats.json"
REJOIN_STATS = {}

def load_rejoin_stats():
    """تحميل إحصائيات إعادة الدخول"""
    global REJOIN_STATS
    try:
        if os.path.exists(REJOIN_STATS_FILE):
            with open(REJOIN_STATS_FILE, 'r', encoding='utf-8') as f:
                REJOIN_STATS = json.load(f)
            print(f"✅ تم تحميل إحصائيات إعادة الدخول")
    except Exception as e:
        print(f"❌ خطأ في تحميل إحصائيات إعادة الدخول: {e}")
        REJOIN_STATS = {}

def save_rejoin_stats():
    """حفظ إحصائيات إعادة الدخول"""
    try:
        with open(REJOIN_STATS_FILE, 'w', encoding='utf-8') as f:
            json.dump(REJOIN_STATS, f, ensure_ascii=False, indent=2)
        print(f"✅ تم حفظ إحصائيات إعادة الدخول")
    except Exception as e:
        print(f"❌ خطأ في حفظ إحصائيات إعادة الدخول: {e}")




async def handle_user_list_system(ws, data, bot_username, is_silent):
    """نظام عرض المستخدمين الفعلي"""
    try:
        msg = data.get(MSG_BODY, '').strip().lower()
        frm = data.get(MSG_FROM, '')
        room = data.get('room', '')
        
        # فقط للبوت الناطق
        if is_silent:
            return
        
        # الأمر .l لعرض المستخدمين
        if msg == ".l":
            print(f"📊 [{bot_username}] طلب قائمة المستخدمين من {frm}")
            
            # الحصول على المستخدمين
            users_in_room = await get_active_users(ws, room)
            
            # إزالة البوت نفسه
            users_in_room = [user for user in users_in_room if user != bot_username]
            
            if not users_in_room:
                await send_group_msg(ws, room, "👻 الغرفة فارغة حالياً")
                return
            
            total_users = len(users_in_room)
            
            # إذا كان 8 أو أقل
            if total_users <= 8:
                users_list = "\n".join([f"• @{user}" for user in users_in_room])
                response = f"""
👥 **المستخدمين في الغرفة ({total_users})**:
{users_list}
                """
                await send_group_msg(ws, room, response)
                return
            
            # إذا كان أكثر من 8
            chunks = [users_in_room[i:i+8] for i in range(0, total_users, 8)]
            
            # حفظ البيانات
            if room not in USER_LISTS_CACHE:
                USER_LISTS_CACHE[room] = {}
            
            USER_LISTS_CACHE[room][bot_username] = {
                "users": users_in_room,
                "chunks": chunks,
                "index": 0,
                "total": total_users,
                "requester": frm,
                "time": time.time()
            }
            
            # عرض المجموعة الأولى
            first_chunk = chunks[0]
            users_list = "\n".join([f"• @{user}" for user in first_chunk])
            
            response = f"""
👥 **المستخدمين في الغرفة ({total_users})**:

**📄 المجموعة 1/{len(chunks)}:**
{users_list}

➡️ اكتب **.nx** لعرض المجموعة التالية
                """
            await send_group_msg(ws, room, response)
            
            # تنظيف بعد 5 دقائق
            asyncio.create_task(clean_user_list_cache(room, bot_username))
            return
        
        # الأمر .nx للمجموعة التالية
        elif msg == ".nx":
            # التحقق من وجود البيانات
            if (room not in USER_LISTS_CACHE or 
                bot_username not in USER_LISTS_CACHE[room]):
                await send_group_msg(ws, room, "⚠️ لا توجد قائمة مستخدمين نشطة")
                return
            
            cache_data = USER_LISTS_CACHE[room][bot_username]
            
            # التحقق من أن الطالب هو نفسه
            if frm != cache_data["requester"]:
                return
            
            # التحقق من المهلة (5 دقائق)
            if time.time() - cache_data["time"] > 300:
                await send_group_msg(ws, room, "⏰ انتهت مهلة القائمة، استخدم .l مجدداً")
                del USER_LISTS_CACHE[room][bot_username]
                return
            
            chunks = cache_data["chunks"]
            current_index = cache_data["index"] + 1
            
            if current_index >= len(chunks):
                await send_group_msg(ws, room, "✅ تم عرض جميع المستخدمين")
                del USER_LISTS_CACHE[room][bot_username]
                return
            
            # عرض المجموعة الجديدة
            current_chunk = chunks[current_index]
            users_list = "\n".join([f"• @{user}" for user in current_chunk])
            
            response = f"""
👥 **المستخدمين في الغرفة ({cache_data['total']})**:

**📄 المجموعة {current_index + 1}/{len(chunks)}:**
{users_list}
                """
            
            # تحديث الفهرس
            USER_LISTS_CACHE[room][bot_username]["index"] = current_index
            USER_LISTS_CACHE[room][bot_username]["time"] = time.time()
            
            # إذا كانت آخر مجموعة
            if current_index == len(chunks) - 1:
                response += "\n✅ هذه آخر مجموعة"
                del USER_LISTS_CACHE[room][bot_username]
            else:
                response += f"\n➡️ اكتب **.nx** لعرض المجموعة التالية"
            
            await send_group_msg(ws, room, response)
            
    except Exception as e:
        print(f"❌ خطأ في نظام عرض المستخدمين: {str(e)}")

async def clean_user_list_cache(room, bot_username):
    """تنظيف الذاكرة المؤقتة بعد 5 دقائق"""
    await asyncio.sleep(300)  # 5 دقائق
    
    if (room in USER_LISTS_CACHE and 
        bot_username in USER_LISTS_CACHE[room]):
        del USER_LISTS_CACHE[room][bot_username]
        
        if not USER_LISTS_CACHE[room]:
            del USER_LISTS_CACHE[room]
        
        print(f"🧹 تم تنظيف ذاكرة قائمة المستخدمين لغرفة {room}")

# إضافة هذا المتغير
ROOM_USERS_CACHE = {}  # {room: {username: {"join_time": timestamp, "status": "active"}}}

async def handle_room_event(ws, data, username, is_silent, bot_rooms, rejoin_attempts):
    try:
        event_type = data.get('type', '')
        room = data.get('room', data.get('name', ''))
        
        # التأكد من وجود مفتاح للغرفة في الذاكرة
        if room not in ROOM_LIVE_USERS:
            ROOM_LIVE_USERS[room] = set()

        # --- معالجة دخول المستخدمين ---
        if event_type == 'user_joined':
            new_user = data.get('username', '')
            if new_user:
                ROOM_LIVE_USERS[room].add(new_user)
                # استدعاء دالة الترحيب الأصلية
           #     await track_visitor(room, new_user, username)

                await wc_user_joined(ws, data, username)
                await check_and_protect_user(ws, data, username)

        # --- معالجة خروج المستخدمين ---
        elif event_type == 'user_left':
            user_left = data.get('username', '')
            if user_left:
                if user_left in ROOM_LIVE_USERS[room]:
                    ROOM_LIVE_USERS[room].remove(user_left)
            
            # (الكود الأصلي لإعادة انضمام البوت إذا طُرد)
            if user_left == username and room in bot_rooms:
                bot_rooms.remove(room)
                await asyncio.sleep(5)
                try:
                    await join_group(ws, room)
                    bot_rooms.append(room)
                except: pass

        # --- معالجة الرسائل ---
        elif event_type == MSG_TYPE_TXT:
            # إضافة مرسل الرسالة للقائمة (لضمان وجوده في حالة عدم رصد دخوله)
            msg_sender = data.get('from', '')
            if msg_sender:
                ROOM_LIVE_USERS[room].add(msg_sender)
            
            await handle_room_messages(ws, data, username, is_silent)

    except Exception as e:
        print(f"Event Error: {e}")


async def handle_auth_failure(username):
    """لا تفعل شيئاً - البوت لا يتوقف"""
    print(f"⚠️ [{username}] فشل المصادقة، سيتم إعادة المحاولة تلقائياً")
    # لا تفعل شيئاً، البوت سيحاول تلقائياً من خلال الحلقة


async def handle_master_assistant_commands(ws, data):
    """معالجة أوامر المساعدين"""
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    to = data.get(MSG_TO, '')
    
    if to == MAIN_BOT_ID:
        # التحقق إذا كان المساعد
        if frm not in MASTER_ASSISTANTS and frm != MASTER_ACCOUNT:
            return
        
        # 1. عرض جميع البوتات
        if msg == "list all bots":
            if not SUB_BOTS:
                await send_pvt_msg(ws, frm, "📭 لا توجد بوتات حالياً")
                return
            
            bots_info = []
            for bot_username, bot_data in SUB_BOTS.items():
                rooms_count = len(bot_data.get('rooms', {}))
                bot_type = "🤫 صامت" if bot_data.get('silent', False) else "🔊 ناطق"
                status = "🟢 متصل" if bot_username in BOT_WS else "🔴 غير متصل"
                
                # الحصول على الماستر الرئيسي
                master_info = ""
                for room, room_info in bot_data.get('rooms', {}).items():
                    master = room_info.get('master', '')
                    if master:
                        master_info = f"👑 @{master}"
                        break
                
                bots_info.append(f"""
🔹 **@{bot_username}** ({bot_type}) {status}
   📊 الغرف: {rooms_count} | {master_info}
   📅 الإنشاء: {bot_data.get('created_at', 'غير معروف')}
                """.strip())
            
            response = f"""
🤖 **جميع البوتات ({len(SUB_BOTS)})**

{chr(10).join(bots_info)}

💡 **أوامر التحكم:**
• `del bot@username` - حذف بوت
• `restart bot@username` - إعادة تشغيل بوت
• `join bot@username@room` - إضافة بوت لغرفة
• `leave bot@username@room` - إخراج بوت من غرفة
            """
            await send_pvt_msg(ws, frm, response)
        
        # 2. حذف أي بوت
        elif msg.startswith("del bot@"):
            target_bot = msg.split("@")[1].strip()
            
            if target_bot in SUB_BOTS:
                # حذف البوت
                await delete_sub_bot(target_bot)
                await send_pvt_msg(ws, frm, f"""
✅ **تم حذف البوت بنجاح**

📛 البوت: @{target_bot}
👤 تم الحذف بواسطة: @{frm}
⏰ الوقت: {datetime.now().strftime('%H:%M:%S')}

🔧 تم إغلاق الاتصال وحذف البيانات
                """)
            else:
                await send_pvt_msg(ws, frm, f"⚠️ البوت @{target_bot} غير موجود")
        
        # 3. إعادة تشغيل أي بوت
        elif msg.startswith("restart bot@"):
            target_bot = msg.split("@")[1].strip()
            
            if target_bot in SUB_BOTS:
                # إعادة تشغيل البوت
                bot_data = SUB_BOTS[target_bot]
                rooms = list(bot_data['rooms'].keys())
                
                if rooms:
                    initial_room = rooms[0]
                    is_silent = bot_data.get('silent', False)
                    
                    # إغلاق الاتصال الحالي إذا كان موجوداً
                    if target_bot in BOT_WS:
                        try:
                            await BOT_WS[target_bot].close()
                        except:
                            pass
                        del BOT_WS[target_bot]
                    
                    # إعادة التشغيل
                    asyncio.create_task(run_sub_bot(target_bot, bot_data['password'], initial_room, is_silent))
                    
                    await send_pvt_msg(ws, frm, f"""
🔄 **تم إعادة تشغيل البوت**

📛 البوت: @{target_bot}
🏠 الغرفة: {initial_room}
👤 تم بواسطة: @{frm}
⏰ الوقت: {datetime.now().strftime('%H:%M:%S')}

📡 جاري الاتصال بالسيرفر...
                    """)
            else:
                await send_pvt_msg(ws, frm, f"⚠️ البوت @{target_bot} غير موجود")
        
        # 4. إضافة بوت لغرفة جديدة
        elif msg.startswith("join bot@"):
            try:
                parts = msg.split("@")
                target_bot = parts[1].strip()
                target_room = "@".join(parts[2:]).strip()
                
                if target_bot in SUB_BOTS:
                    # إضافة الغرفة للبوت
                    if target_room not in SUB_BOTS[target_bot]['rooms']:
                        SUB_BOTS[target_bot]['rooms'][target_room] = {
                            'master': frm,  # المساعد يصبح الماستر
                            'additional_masters': [],
                            'welcome_settings': {
                                'enabled': not SUB_BOTS[target_bot].get('silent', False)
                            }
                        }
                        save_bots_data()
                        
                        # الانضمام للغرفة
                        if target_bot in BOT_WS:
                            ws_connection = BOT_WS[target_bot]
                            await join_group(ws_connection, target_room)
                        
                        await send_pvt_msg(ws, frm, f"""
✅ **تم إضافة البوت للغرفة**

🤖 البوت: @{target_bot}
🏠 الغرفة: {target_room}
👤 المسؤول: @{frm}
⏰ الوقت: {datetime.now().strftime('%H:%M:%S')}

🔊 البوت الآن في الغرفة
                        """)
                    else:
                        await send_pvt_msg(ws, frm, f"⚠️ البوت موجود بالفعل في الغرفة {target_room}")
                else:
                    await send_pvt_msg(ws, frm, f"⚠️ البوت @{target_bot} غير موجود")
            except Exception as e:
                await send_pvt_msg(ws, frm, f"❌ خطأ: {str(e)}")
        
        # 5. إخراج بوت من غرفة
        elif msg.startswith("leave bot@"):
            try:
                parts = msg.split("@")
                target_bot = parts[1].strip()
                target_room = "@".join(parts[2:]).strip()
                
                if target_bot in SUB_BOTS and target_room in SUB_BOTS[target_bot]['rooms']:
                    # مغادرة الغرفة
                    if target_bot in BOT_WS:
                        ws_connection = BOT_WS[target_bot]
                        await leave_group(ws_connection, target_room)
                    
                    # حذف الغرفة من البيانات
                    del SUB_BOTS[target_bot]['rooms'][target_room]
                    
                    # إذا لم تعد هناك غرف، حذف البوت
                    if not SUB_BOTS[target_bot]['rooms']:
                        await delete_sub_bot(target_bot)
                    else:
                        save_bots_data()
                    
                    await send_pvt_msg(ws, frm, f"""
🚪 **تم إخراج البوت من الغرفة**

🤖 البوت: @{target_bot}
🏠 الغرفة: {target_room}
👤 تم بواسطة: @{frm}
⏰ الوقت: {datetime.now().strftime('%H:%M:%S')}

🔧 تم تحديث البيانات
                        """)
                else:
                    await send_pvt_msg(ws, frm, f"⚠️ البوت @{target_bot} غير موجود في الغرفة {target_room}")
            except Exception as e:
                await send_pvt_msg(ws, frm, f"❌ خطأ: {str(e)}")



def save_disabled_bots(disabled_bots):
    """حفظ قائمة البوتات المعطلة"""
    try:
        disabled_file = "disabled_bots.json"
        with open(disabled_file, 'w', encoding='utf-8') as f:
            json.dump(disabled_bots, f, ensure_ascii=False, indent=2)
    except Exception as e:
        print(f"خطأ في حفظ البوتات المعطلة: {e}")
async def disable_bot(username, reason):
    """لا تفعل شيئاً - البوت لا يتوقف"""
    print(f"⚠️ [{username}] كان يمكن تعطيله بسبب: {reason} (ولكن البوت لا يتوقف)")
    # لا تفعل شيئاً
async def send_heartbeat(ws):
    """إرسال نبضات قلب للحفاظ على الاتصال"""
    try:
        await ws.send(json.dumps({
            "handler": "heartbeat",
            "id": gen_random_str(10),
            "timestamp": int(time.time())
        }))
    except Exception as e:
        print(f"💓 خطأ في إرسال النبضة: {str(e)}")

async def handle_main_bot_commands(ws, data):
    msg = data.get(MSG_BODY, '').strip()
    frm = data.get(MSG_FROM, '')
    to = data.get(MSG_TO, '')

    # التحقق من أن الرسالة في خاص البوت الرئيسي
    if to == MAIN_BOT_ID:
        # معالجة أوامر المساعدين أولاً
        await handle_master_assistant_commands(ws, data)
        if msg.startswith("als@"):
            # التحقق من أن المرسل هو الماستر الرئيسي فقط
            if frm != MASTER_ACCOUNT:
                await send_pvt_msg(ws, frm, "⛔ هذا الأمر متاح فقط للماستر الرئيسي @{MASTER_ACCOUNT}")
                return
            
            # استخراج النص المراد إرساله
            message_text = msg[4:].strip()  # إزالة "als@" من البداية
            
            if not message_text:
                await send_pvt_msg(ws, frm, "⚠️ يرجى كتابة الرسالة بعد als@\nمثال: als@مرحبا بالجميع")
                return
            
            # إرسال إشعار للمرسل بأن الطلب قيد التنفيذ
            await send_pvt_msg(ws, frm, f"📢 جاري إرسال الرسالة إلى جميع البوتات الناطقة...")
            
            # إحصائيات الإرسال
            success_count = 0
            failed_count = 0
            rooms_count = 0
            bots_sent_to = []
            
            # إرسال الرسالة إلى جميع البوتات الناطقة في جميع الغرف
            for sub_bot, bot_data in SUB_BOTS.items():
                # نرسل فقط عبر البوتات الناطقة (غير الصامتة)
                if not bot_data.get('silent', False):
                    bot_rooms = bot_data.get('rooms', {})
                    bot_sent = False
                    
                    for room_name in bot_rooms.keys():
                        try:
                            sub_ws = get_ws_for_bot(sub_bot)
                            if sub_ws:
                                # تنسيق الرسالة بشكل جميل
                                formatted_message = f"""{message_text}"""
                                
                                await send_group_msg(sub_ws, room_name, formatted_message)
                                success_count += 1
                                rooms_count += 1
                                bot_sent = True
                                
                                # تأخير بسيط بين الرسائل لمنع السبام
                                await asyncio.sleep(0.5)
                            else:
                                failed_count += 1
                                
                        except Exception as e:
                            print(f"❌ خطأ في إرسال als@ إلى {sub_bot} في {room_name}: {e}")
                            failed_count += 1
                    
                    if bot_sent:
                        bots_sent_to.append(sub_bot)
            
            # إرسال تقرير مفصل للمرسل
            report = f"""
✅ **تقرير إرسال الرسالة**

📊 **الإحصائيات:**
• ✅ الرسائل المرسلة: {success_count}
• ❌ الرسائل الفاشلة: {failed_count}
• 🏠 عدد الغرف: {rooms_count}
• 🤖 عدد البوتات: {len(bots_sent_to)}

💬 **نص الرسالة:** {message_text}
            """
            
            await send_pvt_msg(ws, frm, report)
            return
        # الأوامر الجديدة
        if msg == "stats@full":
            # إحصائيات كاملة
            await send_complete_stats(ws, frm)
            return
            
        elif msg == "backup@now":
            # نسخ احتياطي فوري
            if frm == MASTER_ACCOUNT or frm in MASTER_ASSISTANTS:
                save_all_data()
                await send_pvt_msg(ws, frm, "✅ تم إنشاء نسخة احتياطية كاملة")
            return
            
        elif msg == "system@info":
            # معلومات النظام
            await send_system_info(ws, frm)
            return
        
        # الأمر التوثيق - السماح للماستر والمساعدين
        if msg.startswith("vy@"):
            # التحقق من الصلاحيات
            if frm == MASTER_ACCOUNT or frm in MASTER_ASSISTANTS:
                username_to_verify = msg.split("@")[-1].strip()
                if await verify_user(ws, frm, username_to_verify):
                    # تم التوثيق في الدالة السابقة
                    pass
                else:
                    await send_pvt_msg(ws, frm, f"⚠️ الحساب @{username_to_verify} موثق بالفعل أو حدث خطأ")
            else:
                await send_pvt_msg(ws, frm, "⛔ ليس لديك صلاحية توثيق الحسابات")
            return
        
        # معالجة أمر البث - السماح للماستر والمساعدين
        if msg.startswith("all@"):
            # التحقق من الصلاحيات
            if frm == MASTER_ACCOUNT or frm in MASTER_ASSISTANTS:
                message_content = msg[4:].strip()
                
                if not message_content:
                    await send_pvt_msg(ws, frm, "⚠️ يرجى كتابة الرسالة بعد all@")
                    return
                    
                # إرسال الرسالة إلى جميع الغرف عبر البوتات الناطقة
                success_count = 0
                for sub_bot, bot_data in SUB_BOTS.items():
                    if not bot_data.get('silent', False):  # نرسل فقط عبر البوتات الناطقة
                        for room_name in bot_data['rooms']:
                            try:
                                sub_ws = get_ws_for_bot(sub_bot)
                                if sub_ws:
                                    await send_group_msg(sub_ws, room_name, 
                                        f"{message_content}\n\n"
                                        f"✅ إرسال من: @{frm}"
                                    )
                                    success_count += 1
                            except Exception as e:
                                print(f"Error broadcasting to {room_name}: {e}")

                await send_pvt_msg(ws, frm, f"✅ تم إرسال الرسالة إلى {success_count} غرفة بنجاح")
            else:
                await send_pvt_msg(ws, frm, "⛔ ليس لديك صلاحية إرسال رسائل للجميع")
            return
            
    if msg.startswith("tx@") or msg.startswith("hb@"):
        try:
            parts = [p.strip() for p in msg.split('@') if p.strip()]
            if len(parts) < 4:
                raise ValueError("يجب إدخال جميع الحقول: يوزر، باسورد، غرفة")
                
            username = parts[1]
            password = parts[2]
            room = "@".join(parts[3:])  # دعم أسماء الغرف التي تحتوي على @
            is_silent = msg.startswith("hb@")
            
            await send_pvt_msg(ws, frm, 
                f"🚀 جاري إنشاء البوت الخاص بك...\n"
                f"• اليوزر: @{username}\n"
                f"• الغرفة: {room}\n"
                f"• النوع: {'صامت 🤫' if is_silent else 'ناطق 🔊'}\n\n"
                f"⏳ قد تستغرق العملية حتى 20 ثانية..."
            )
            
            success, result_msg = await create_sub_bot(ws, frm, username, password, room, is_silent)
            await send_pvt_msg(ws, frm, result_msg)
            
        except Exception as e:
            error_msg = f"""
❌ خطأ في معالجة الأمر:

الخطأ: {str(e)}

الاستخدام الصحيح:
{'hb@' if msg.startswith('hb@') else 'tx@'}username@password@room

مثال:
tx@music_tx@MyPass123@غرفة-الموسيقى
"""
            await send_pvt_msg(ws, frm, error_msg)

    if msg.lower() == "help":
        help_msg = """
🌟 *قائمة الأوامر الرئيسية* 🌟
━━━━━━━━━━━━━━━━━━
🛠️ *إدارة البوتات*:
├─ tx@username@password@room` - إنشاء بوت ناطق 🔊
├─ `hb@username@password@room` - إنشاء بوت صامت 🤫
├─ `list bots` - عرض جميع البوتات 📋
└─ `del@username` - حذف بوت 🗑️

💡 *لرؤية الأقسام الأخرى*:
↳ ارسل `h2` للنظام الاقتصادي 💰
"""
        await send_pvt_msg(ws, frm, help_msg)
        return
    
    if msg.lower() == "h2":
        help_msg = """
استثمار` - عرض الأراضي المتاحة 📊
شراء [رقم]` - شراء أرض (1-عادية 🟩 | 2-مميزة 🟦 | 3-ذهبية 🟨)
ارضي` - عرض محفظتك العقارية 🏠
حصاد [رقم]` - جني أرباح الأ��ض 🌾
ترقية [رقم]` - تحسين مستوى الأرض ⬆️
بيع [رقم]` - بيع الأرض 💸
↳ ارسل `h3` للألعاب والتحديات 🎮"""
        await send_pvt_msg(ws, frm, help_msg)
        return
    
    if msg.lower() == "h3":
        help_msg = """
سباق` - سباق خيول 🐎
لعبه` - تحدّي غرف 🏟️
كلمة` - ترتيب الكلمات 🔠
مسابقة` - مسابقة رياضيات ➗
مطعم` - إدارة مطعم (5 دقائق/طلب) 🍽️
نقاطي` - عرض رصيدك من النقاط 💎
↳ ارسل `h4` للتغريدات والكنوز 📢"""
        await send_pvt_msg(ws, frm, help_msg)
        return
    
    if msg.lower() == "h4":
        help_msg = """
🐦 *التغريدات*:
├─ `tw@نص` - إنشاء تغريدة جديدة ✏️
└─ `tt` - عرض تغريدة عشوائية 🎲
💰 *كنز الذهب*:
└─ `كنز` - للبحث عن الكنز (يظهر كل 3 دقائق) 💎
↳ ارسل `h5` لأوامر الإدارة ⚙️"""
        await send_pvt_msg(ws, frm, help_msg)
        return
    
    if msg.lower() == "h5":
        help_msg = """
⚙️ *أوامر التحكم (للمدراء فقط)* ⚙️
━━━━━━━━━━━━━━━━━━
👑 *إدارة الصلاحيات*:
├─ `mas!username` - منح صلاحية ماستر 👨‍💼
└─ `unmas!username` - سحب صلاحية ماستر �

🔙 *العودة للقائمة الرئيسية*:
↳ ارسل `help` لعرض جميع الأقسام 🏠
        """
        await send_pvt_msg(ws, frm, help_msg)
        return

    
    elif msg.lower() == "list bots":
        if not SUB_BOTS:
            await send_pvt_msg(ws, frm, "لا توجد بوتات فرعية حالياً.")
        else:
            bots_list = []
            for bot, info in SUB_BOTS.items():
                if any(room_info.get('master') == frm for room_info in info['rooms'].values()):
                    rooms = ", ".join(info['rooms'].keys())
                    bot_type = "صامت" if info.get('silent', False) else "ناطق"
                    bots_list.append(f"🔹 {bot} ({bot_type}) → الغرف: {rooms}")
            
            if bots_list:
                await send_pvt_msg(ws, frm, "بوتاتك الفرعية:\n" + "\n".join(bots_list))
            else:
                await send_pvt_msg(ws, frm, "ليس لديك أي بوتات فرعية.")
    
    elif msg.startswith("del@"):
        bot_name = msg.replace("del@", "").strip()
        if bot_name in SUB_BOTS:
            is_master = any(
                room_info.get('master') == frm 
                for room_info in SUB_BOTS[bot_name]['rooms'].values()
            )
            
            if is_master:
                await delete_sub_bot(bot_name)
                await send_pvt_msg(ws, frm, f"تم حذف البوت {bot_name}\n انتظر دقيقه ثم سوف يخرج من غرفتك")
            else:
                await send_pvt_msg(ws, frm, "⚠️ لا يمكنك حذف هذا البوت. فقط منشئ البوت يمكنه حذفه.")
        else:
            await send_pvt_msg(ws, frm, f"⚠️ لا يوجد بوت بهذا الاسم: {bot_name}")



# أضف في الثوابت
FARMING_GAME = {
    "crops": {
        "wheat": {"name": "🌾 قمح", "growth_time": 300, "yield": 100, "cost": 50},
        "corn": {"name": "🌽 ذرة", "growth_time": 600, "yield": 200, "cost": 100},
        "carrot": {"name": "🥕 جزر", "growth_time": 450, "yield": 150, "cost": 75},
        "tomato": {"name": "🍅 طماطم", "growth_time": 540, "yield": 180, "cost": 90},
        "strawberry": {"name": "🍓 فراولة", "growth_time": 720, "yield": 300, "cost": 150}
    },
    "max_fields": 5,
    "watering_boost": 1.2,
    "fertilizer_boost": 1.5
}

FARMERS = {}  # {username: farm_data}

class VirtualFarm:
    def __init__(self, owner):
        self.owner = owner
        self.capital = 10000  # رأس مال ابتدائي
        self.branches = {
            "main": {
                "type": "field",
                "workers": [],
                "level": 1,
                "income": 0
            }
        }
        self.employees = []
        self.total_income = 0
        self.total_expenses = 0
        self.last_salary_date = time.time()
        self.creation_date = time.time()
        self.level = 1
        self.reputation = 0
        self.technology_level = 1
        self.marketing_level = 1
        # إضافة حقول الزراعة
        self.fields = []
        self.money = 1000
        self.last_harvest = time.time()
        self.experience = 0
    def plant_crop(self, crop_type):
        """زراعة محصول في حقل"""
        if crop_type not in FARMING_GAME["crops"]:
            return False, "نوع المحصول غير موجود"
        
        crop = FARMING_GAME["crops"][crop_type]
        
        if self.money < crop["cost"]:
            return False, "رصيدك غير كافي"
        
        if len(self.fields) >= FARMING_GAME["max_fields"] * self.level:
            return False, f"وصلت للحد الأقصى للحقول ({FARMING_GAME['max_fields'] * self.level})"
        
        self.money -= crop["cost"]
        
        field_data = {
            "crop": crop_type,
            "planted_time": time.time(),
            "growth_time": crop["growth_time"],
            "status": "growing",
            "watered": False,
            "fertilized": False,
            "yield": crop["yield"]
        }
        
        self.fields.append(field_data)
        
        return True, f"تم زراعة {CROP_TRANSLATION.get(crop_type, crop_type)} بنجاح"
    
    def water_field(self, field_index):
        """ري حقل"""
        if 0 <= field_index < len(self.fields):
            if not self.fields[field_index]["watered"]:
                self.fields[field_index]["watered"] = True
                self.fields[field_index]["growth_time"] *= 0.8  # تقليل وقت النمو 20%
                return True, "تم ري الحقل بنجاح"
            else:
                return False, "هذا الحقل مُروي بالفعل"
        return False, "رقم الحقل غير صحيح"
    
    def harvest_field(self, field_index):
        """حصاد محصول"""
        if 0 <= field_index < len(self.fields):
            field = self.fields[field_index]
            
            if time.time() - field["planted_time"] < field["growth_time"]:
                time_left = field["growth_time"] - (time.time() - field["planted_time"])
                minutes = int(time_left // 60)
                seconds = int(time_left % 60)
                return False, f"المحصول لم ينضج بعد! ({minutes}:{seconds:02d})"
            
            # حساب المحصول
            base_yield = field["yield"]
            multiplier = 1.0
            
            if field["watered"]:
                multiplier *= FARMING_GAME["watering_boost"]
            if field["fertilized"]:
                multiplier *= FARMING_GAME["fertilizer_boost"]
            
            harvest_amount = int(base_yield * multiplier)
            self.money += harvest_amount
            
            # إزالة الحقل
            self.fields.pop(field_index)
            self.last_harvest = time.time()
            
            return True, f"حصاد ناجح! +{harvest_amount} 💰"
        
        return False, "رقم الحقل غير صحيح"

# أضف في FARMING_GAME أو بجانبه
CROP_TRANSLATION = {
    "قمح": "wheat",
    "ذرة": "corn",
    "جزر": "carrot",
    "طماطم": "tomato",
    "فراولة": "strawberry",
    "wheat": "قمح",
    "corn": "ذرة",
    "carrot": "جزر",
    "tomato": "طماطم",
    "strawberry": "فراولة"
}


async def handle_farming_game(ws, data, bot_username, is_silent):
    """لعبة الزراعة المحاكية"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    

    # تهيئة المزرعة
    if frm not in FARMERS:
        FARMERS[frm] = VirtualFarm(frm)
    
    farm = FARMERS[frm]
    
    # عرض المزرعة
    if msg == "مزرعتي":
        url = "https://up6.cc/2026/01/176913837245191.png"
        await send_group_image(ws, room, url)
        farm_status = f"""
🌾━━━━━━━━━━━━━━━━━━🌾
   **مزرعة @{frm}** 👨‍🌾
   
   💰 الرصيد: {farm.money} نقطة
   📊 المستوى: {farm.level}
   ⭐ الخبرة: {farm.experience}/{farm.level * 100}
   🏞️ الحقول: {len(farm.fields)}/{FARMING_GAME['max_fields'] * farm.level}
   
   🌱 **الحقول:**
"""
        if farm.fields:
            for i, field in enumerate(farm.fields):
                time_left = field["growth_time"] - (time.time() - field["planted_time"])
                minutes = int(time_left // 60)
                seconds = int(time_left % 60)
                
                # ترجمة نوع المحصول للعربية
                crop_name_ar = CROP_TRANSLATION.get(field["crop"], field["crop"])
                status_icon = "💧" if field["watered"] else "🌵"
                status_icon += "🧴" if field["fertilized"] else ""
                
                farm_status += f"   {i+1}. {crop_name_ar} - {minutes}:{seconds:02d} {status_icon}\n"
        else:
            farm_status += "   لا توجد محاصيل مزروعة\n"
        
        farm_status += f"""
🌱 **المحاصيل المتاحة:**
"""
        for crop_type, crop_info in FARMING_GAME["crops"].items():
            crop_name_ar = CROP_TRANSLATION.get(crop_type, crop_type)
            farm_status += f"   • {crop_name_ar}: {crop_info['yield']} 💰 | {crop_info['growth_time']//60} دقيقة | {crop_info['cost']} 💵\n"
        
        farm_status += f"""
🌾━━━━━━━━━━━━━━━━━━🌾
   **الأوامر:**
   • `ازرع [اسم_المحصول]` - زراعة محصول
   • `اسقي [رقم_الحقل]` - ري الحقل
   • `احصد [رقم_الحقل]` - حصاد المحصول
   • `بيع` - بيع المحاصيل
🌾━━━━━━━━━━━━━━━━━━🌾
        """
        
        await send_group_msg(ws, room, farm_status)
    
    # زراعة محصول
    elif msg.startswith("ازرع "):
        try:
            crop_name_ar = msg.split(" ")[1].strip()
            
            # ترجمة الاسم العربي إلى الإنجليزي
            crop_type = None
            for eng, ar in CROP_TRANSLATION.items():
                if ar == crop_name_ar:
                    crop_type = eng
                    break
            
            if not crop_type:
                # إذا لم يجد ترجمة، جرب استخدام النص مباشرة
                crop_type = crop_name_ar.lower()
            
            print(f"🌱 محاولة زراعة: {crop_name_ar} -> {crop_type}")
            
            # التحقق من وجود المحصول
            if crop_type not in FARMING_GAME["crops"]:
                await send_group_msg(ws, room,
                    f"⚠️ نوع المحصول غير موجود!\n"
                    f"المحاصيل المتاحة:\n"
                    f"• قمح\n• ذرة\n• جزر\n• طماطم\n• فراولة"
                )
                return
            
            success, message = farm.plant_crop(crop_type)
            
            if success:
                crop_info = FARMING_GAME["crops"][crop_type]
                crop_name_display = CROP_TRANSLATION.get(crop_type, crop_type)
                
                await send_group_msg(ws, room,
                    f"""
🌱━━━━━━━━━━━━━━━━━━🌱
   **زراعة ناجحة!** ✅
   
   👨‍🌾 المزارع: @{frm}
   🌱 المحصول: {crop_name_display}
   ⏳ وقت النمو: {crop_info['growth_time']//60} دقيقة
   💰 التكلفة: {crop_info['cost']}
   
   💧 لا تنسَ ري المحصول!
🌱━━━━━━━━━━━━━━━━━━🌱
                    """
                )
            else:
                await send_group_msg(ws, room, f"⚠️ {message}")
                
        except Exception as e:
            print(f"❌ خطأ في الزراعة: {str(e)}")
            await send_group_msg(ws, room,
                f"⚠️ استخدم: `ازرع [اسم_المحصول]`\n"
                f"المحاصيل: قمح، ذرة، جزر، طماطم، فراولة"
            )
    
    # ري الحقل
    elif msg.startswith("اسقي "):
        try:
            field_index = int(msg.split(" ")[1].strip()) - 1
            success, message = farm.water_field(field_index)
            
            if success:
                await send_group_msg(ws, room,
                    f"""
💧━━━━━━━━━━━━━━━━━━💧
   **ري ناجح!** ✅
   
   👨‍🌾 المزارع: @{frm}
   🏞️ الحقل: {field_index + 1}
   
   ⏱️ وقت النمو قل 20%
   🌱 المحصول ينمو أسرع!
💧━━━━━━━━━━━━━━━━━━💧
                    """
                )
            else:
                await send_group_msg(ws, room, f"⚠️ {message}")
                
        except Exception as e:
            await send_group_msg(ws, room, "⚠️ استخدم: `اسقي [رقم_الحقل]`\nمثال: اسقي 1")
    
    # حصاد المحصول
    elif msg.startswith("احصد "):
        try:
            field_index = int(msg.split(" ")[1].strip()) - 1
            success, message = farm.harvest_field(field_index)
            
            if success:
                await send_group_msg(ws, room,
                    f"""
🎉━━━━━━━━━━━━━━━━━━🎉
   **حصاد ناجح!** 🏆
   
   👨‍🌾 المزارع: @{frm}
   🏞️ الحقل: {field_index + 1}
   
   📈 {message}
   
   🌾 استمر في الزراعة!
🎉━━━━━━━━━━━━━━━━━━🎉
                    """
                )
            else:
                await send_group_msg(ws, room, f"⚠️ {message}")
                
        except Exception as e:
            await send_group_msg(ws, room, "⚠️ استخدم: `احصد [رقم_الحقل]`\nمثال: احصد 1")
    
    # بيع المحاصيل
    elif msg == "بيع":
        if not farm.fields:
            await send_group_msg(ws, room, "⚠️ لا توجد محاصيل للبيع!")
            return
        
        total_sales = 0
        fields_sold = 0
        
        # بيع جميع المحاصيل الناضجة
        for i in range(len(farm.fields)-1, -1, -1):
            field = farm.fields[i]
            if time.time() - field["planted_time"] >= field["growth_time"]:
                # حساب القيمة
                base_yield = field["yield"]
                multiplier = 1.0
                
                if field["watered"]:
                    multiplier *= FARMING_GAME["watering_boost"]
                if field["fertilized"]:
                    multiplier *= FARMING_GAME["fertilizer_boost"]
                
                sale_value = int(base_yield * multiplier * 0.8)  # 80% من القيمة
                total_sales += sale_value
                fields_sold += 1
                
                farm.fields.pop(i)
        
        if fields_sold > 0:
            farm.money += total_sales
            await send_group_msg(ws, room,
                f"""
💰━━━━━━━━━━━━━━━━━━💰
   **بيع جماعي!** 📦
   
   👨‍🌾 المزارع: @{frm}
   📦 عدد المحاصيل: {fields_sold}
   💰 الإجمالي: +{total_sales} نقطة
   💵 الرصيد الجديد: {farm.money}
   
   🏪 تم البيع في السوق!
💰━━━━━━━━━━━━━━━━━━💰
                """
            )
        else:
            await send_group_msg(ws, room, "⚠️ لا توجد محاصيل ناضجة للبيع بعد!")
# أضف في الثوابت
CONSTRUCTION_GAME = {
    "buildings": {
        "house": {"name": "🏠 منزل", "cost": 1000, "build_time": 600, "income": 50, "workers": 2},
        "shop": {"name": "🏪 متجر", "cost": 2000, "build_time": 1200, "income": 100, "workers": 3},
        "hotel": {"name": "🏨 فندق", "cost": 5000, "build_time": 1800, "income": 250, "workers": 5},
        "factory": {"name": "🏭 مصنع", "cost": 10000, "build_time": 3600, "income": 500, "workers": 10},
        "skyscraper": {"name": "🏙️ ناطحة سحاب", "cost": 50000, "build_time": 7200, "income": 2000, "workers": 20}
    },
    "max_buildings": 10,
    "workers": {
        "basic": {"name": "👷 عامل", "salary": 100, "productivity": 1.0},
        "skilled": {"name": "👨‍🔧 عامل ماهر", "salary": 200, "productivity": 1.5},
        "engineer": {"name": "👨‍💼 مهندس", "salary": 500, "productivity": 2.0},
        "manager": {"name": "👨‍💼 مدير", "salary": 1000, "productivity": 3.0}
    }
}

CONSTRUCTORS = {}  # {username: city_data}

class VirtualCity:
    def __init__(self, mayor):
        self.mayor = mayor
        self.buildings = []
        self.workers = []
        self.money = 5000
        self.population = 0
        self.happiness = 100
        self.last_collection = time.time()
        
    def build_building(self, building_type):
        if building_type not in CONSTRUCTION_GAME["buildings"]:
            return False, "نوع المبنى غير موجود"
        
        building = CONSTRUCTION_GAME["buildings"][building_type]
        
        if self.money < building["cost"]:
            return False, "رصيدك غير كافي"
        
        if len(self.buildings) >= CONSTRUCTION_GAME["max_buildings"]:
            return False, "وصلت للحد الأقصى من المباني"
        
        self.money -= building["cost"]
        
        building_data = {
            "type": building_type,
            "name": building["name"],
            "start_time": time.time(),
            "build_time": building["build_time"],
            "status": "under_construction",
            "income": building["income"],
            "workers_needed": building["workers"],
            "workers_assigned": 0
        }
        
        self.buildings.append(building_data)
        self.population += building["workers"] * 3  # كل عامل = 3 أشخاص في العائلة
        
        return True, f"بدأ بناء {building['name']}!"
    
    def assign_worker(self, building_index, worker_type="basic"):
        if 0 <= building_index < len(self.buildings):
            building = self.buildings[building_index]
            
            if building["status"] != "completed":
                return False, "المبنى قيد الإنشاء"
            
            if building["workers_assigned"] >= building["workers_needed"]:
                return False, "المبنى مكتمل العمالة"
            
            if worker_type not in CONSTRUCTION_GAME["workers"]:
                return False, "نوع العامل غير موجود"
            
            worker = CONSTRUCTION_GAME["workers"][worker_type]
            
            if self.money < worker["salary"]:
                return False, "رصيدك غير كافي لرواتب العامل"
            
            worker_data = {
                "type": worker_type,
                "name": worker["name"],
                "salary": worker["salary"],
                "productivity": worker["productivity"],
                "hired_time": time.time(),
                "building_index": building_index
            }
            
            self.workers.append(worker_data)
            building["workers_assigned"] += 1
            self.population += 1
            
            return True, f"تم توظيف {worker['name']} في {building['name']}"
        
        return False, "رقم المبنى غير صحيح"
    
    def collect_income(self):
        current_time = time.time()
        time_diff = current_time - self.last_collection
        
        total_income = 0
        
        for building in self.buildings:
            if building["status"] == "completed" and building["workers_assigned"] > 0:
                # حساب دخل المبنى
                building_income = building["income"] * (time_diff / 3600)  # دخل بالساعة
                
                # تطبيق إنتاجية العمال
                building_workers = [w for w in self.workers if w["building_index"] == self.buildings.index(building)]
                productivity_multiplier = sum(w["productivity"] for w in building_workers) / len(building_workers) if building_workers else 1.0
                
                total_income += building_income * productivity_multiplier
        
        # خصم الرواتب
        total_salaries = sum(w["salary"] for w in self.workers) * (time_diff / 86400)  # رواتب يومية
        
        net_income = total_income - total_salaries
        self.money += net_income
        self.last_collection = current_time
        
        return net_income

# أضف قاموس ترجمة المباني
BUILDING_TRANSLATION = {
    "منزل": "house",
    "متجر": "shop", 
    "فندق": "hotel",
    "مصنع": "factory",
    "ناطحة": "skyscraper",
    "ناطحة سحاب": "skyscraper",
    "house": "منزل",
    "shop": "متجر",
    "hotel": "فندق", 
    "factory": "مصنع",
    "skyscraper": "ناطحة سحاب"
}

# أضف ترجمة العمال
WORKER_TRANSLATION = {
    "عامل": "basic",
    "عامل ماهر": "skilled",
    "مهندس": "engineer", 
    "مدير": "manager",
    "basic": "عامل",
    "skilled": "عامل ماهر",
    "engineer": "مهندس",
    "manager": "مدير"
}

# عدّل دالة handle_construction_game
async def handle_construction_game(ws, data, bot_username, is_silent):
    """لعبة البناء والمعمار"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # إرسال صورة البناء أولاً
    await send_game_image(ws, room, "construction", "")
    await asyncio.sleep(1)
    
    # تهيئة المدينة
    if frm not in CONSTRUCTORS:
        CONSTRUCTORS[frm] = VirtualCity(frm)
    
    city = CONSTRUCTORS[frm]
    
    # عرض المدينة
    if msg == "مدينتي":
        # جمع الدخل أولاً
        income = city.collect_income()
        
        city_status = f"""
🏙️━━━━━━━━━━━━━━━━━━🏙️
   **مدينة @{frm}** 🏗️
   
   👑 العمدة: @{frm}
   💰 الخزينة: {city.money:.0f} نقطة
   👥 السكان: {city.population}
   😊 الرضا: {city.happiness}%
   
   📊 **الدخل الأخير:** {income:+.0f} نقطة
   
   🏗️ **المباني ({len(city.buildings)}):**
"""
        if city.buildings:
            for i, building in enumerate(city.buildings):
                if building["status"] == "under_construction":
                    time_left = building["build_time"] - (time.time() - building["start_time"])
                    minutes = int(time_left // 60)
                    hours = int(minutes // 60)
                    minutes %= 60
                    
                    building_name_ar = BUILDING_TRANSLATION.get(building["type"], building["type"])
                    city_status += f"   {i+1}. {building_name_ar} - ⏳ {hours}:{minutes:02d}\n"
                else:
                    building_name_ar = BUILDING_TRANSLATION.get(building["type"], building["type"])
                    city_status += f"   {i+1}. {building_name_ar} - ✅ | 👷 {building['workers_assigned']}/{building['workers_needed']}\n"
        else:
            city_status += "   لا توجد مباني\n"
        
        city_status += f"""
👷 **العمال ({len(city.workers)}):**
"""
        if city.workers:
            for worker in city.workers:
                worker_name_ar = WORKER_TRANSLATION.get(worker["type"], worker["type"])
                if worker["building_index"] < len(city.buildings):
                    building_name_ar = BUILDING_TRANSLATION.get(city.buildings[worker["building_index"]]["type"], "مبنى")
                else:
                    building_name_ar = "لا شيء"
                city_status += f"   • {worker_name_ar} - 💰 {worker['salary']}/يوم | 🏗️ {building_name_ar}\n"
        else:
            city_status += "   لا يوجد عمال\n"
        
        city_status += f"""
🏙️━━━━━━━━━━━━━━━━━━🏙️
   **الأوامر:**
   • `ابنِ [اسم_المبنى]` - بناء مبنى جديد
   • `وظف [رقم_المبنى] [نوع_العامل]` - توظيف عامل
   • `جمع` - جمع الأرباح
   • `هدم [رقم_المبنى]` - هدم مبنى
🏙️━━━━━━━━━━━━━━━━━━🏙️
        """
        
        await send_group_msg(ws, room, city_status)
    
    # بناء مبنى
    elif msg.startswith("ابنِ "):
        try:
            building_name_ar = msg.split(" ")[1].strip()
            
            # ترجمة الاسم العربي إلى الإنجليزي
            building_type = None
            for eng, ar in BUILDING_TRANSLATION.items():
                if ar == building_name_ar:
                    building_type = eng
                    break
            
            if not building_type:
                building_type = building_name_ar.lower()
            
            print(f"🏗️ محاولة بناء: {building_name_ar} -> {building_type}")
            
            if building_type not in CONSTRUCTION_GAME["buildings"]:
                await send_group_msg(ws, room,
                    f"⚠️ نوع المبنى غير موجود!\n"
                    f"المباني المتاحة:\n"
                    f"• منزل\n• متجر\n• فندق\n• مصنع\n• ناطحة سحاب"
                )
                return
            
            success, message = city.build_building(building_type)
            
            if success:
                building = CONSTRUCTION_GAME["buildings"][building_type]
                build_hours = building["build_time"] // 3600
                build_minutes = (building["build_time"] % 3600) // 60
                
                building_name_display = BUILDING_TRANSLATION.get(building_type, building_type)
                
                await send_group_msg(ws, room,
                    f"""
🏗️━━━━━━━━━━━━━━━━━━🏗️
   **بدء بناء جديد!** 🎉
   
   👷 البنّاء: @{frm}
   🏗️ المبنى: {building_name_display}
   💰 التكلفة: {building['cost']} نقطة
   ⏳ وقت البناء: {build_hours} ساعة {build_minutes} دقيقة
   📈 الدخل: {building['income']}/ساعة
   👷 العمال المطلوبين: {building['workers']}
   
   🔨 جاري البناء...
🏗️━━━━━━━━━━━━━━━━━━🏗️
                    """
                )
                
                # جدولة اكتمال البناء
                asyncio.create_task(complete_building(frm, building_type, room, bot_username))
                
            else:
                await send_group_msg(ws, room, f"⚠️ {message}")
                
        except Exception as e:
            print(f"❌ خطأ في البناء: {str(e)}")
            await send_group_msg(ws, room,
                f"⚠️ استخدم: `ابنِ [اسم_المبنى]`\n"
                f"المباني: منزل، متجر، فندق، مصنع، ناطحة سحاب"
            )
    
    # توظيف عامل
    elif msg.startswith("وظف "):
        try:
            parts = msg.split(" ")
            if len(parts) >= 3:
                building_index = int(parts[1].strip()) - 1
                worker_name_ar = parts[2].strip()
                
                # ترجمة نوع العامل
                worker_type = None
                for eng, ar in WORKER_TRANSLATION.items():
                    if ar == worker_name_ar:
                        worker_type = eng
                        break
                
                if not worker_type:
                    worker_type = worker_name_ar.lower()
                
                print(f"👷 محاولة توظيف: {worker_name_ar} -> {worker_type}")
                
                success, message = city.assign_worker(building_index, worker_type)
                
                if success:
                    worker = CONSTRUCTION_GAME["workers"][worker_type]
                    building_name = BUILDING_TRANSLATION.get(city.buildings[building_index]["type"], "مبنى")
                    
                    await send_group_msg(ws, room,
                        f"""
👷━━━━━━━━━━━━━━━━━━👷
   **توظيف جديد!** ✅
   
   👑 العمدة: @{frm}
   👷 العامل: {WORKER_TRANSLATION.get(worker_type, worker_type)}
   🏗️ مكان العمل: {building_name}
   💰 الراتب: {worker['salary']}/يوم
   📈 الإنتاجية: {worker['productivity']}x
   
   💼 أهلاً بالعامل الجديد!
👷━━━━━━━━━━━━━━━━━━👷
                        """
                    )
                else:
                    await send_group_msg(ws, room, f"⚠️ {message}")
            else:
                await send_group_msg(ws, room, 
                    "⚠️ استخدم: `وظف [رقم_المبنى] [نوع_العامل]`\n"
                    "أنواع العمال: عامل، عامل ماهر، مهندس، مدير"
                )
                
        except Exception as e:
            print(f"❌ خطأ في التوظيف: {str(e)}")
            await send_group_msg(ws, room, "⚠️ خطأ في التوظيف")
    
    # جمع الأرباح
    elif msg == "جمع":
        income = city.collect_income()
        await send_group_msg(ws, room,
            f"""
💰━━━━━━━━━━━━━━━━━━💰
   **جمع الأرباح!** 💵
   
   👑 العمدة: @{frm}
   🏗️ المباني العاملة: {len([b for b in city.buildings if b['status'] == 'completed'])}
   👷 عدد العمال: {len(city.workers)}
   💰 الإجمالي: {income:+.0f} نقطة
   💵 الرصيد الجديد: {city.money:.0f}
   
   🏦 تم التحصيل!
💰━━━━━━━━━━━━━━━━━━💰
            """
        )
    
    # هدم مبنى
    elif msg.startswith("هدم "):
        try:
            building_index = int(msg.split(" ")[1].strip()) - 1
            
            if 0 <= building_index < len(city.buildings):
                building_type = city.buildings[building_index]["type"]
                building_name = BUILDING_TRANSLATION.get(building_type, building_type)
                
                # حذف العمال المرتبطين بالمبنى
                city.workers = [w for w in city.workers if w["building_index"] != building_index]
                
                # حذف المبنى
                del city.buildings[building_index]
                
                await send_group_msg(ws, room,
                    f"""
🧨━━━━━━━━━━━━━━━━━━🧨
   **هدم مبنى!** 💥
   
   👑 العمدة: @{frm}
   🏗️ المبنى: {building_name}
   🗑️ الحالة: تم الهدم
   👷 العمال المفصولين: تم فصل جميع عمال المبنى
   
   📉 خسارة في المدينة!
🧨━━━━━━━━━━━━━━━━━━🧨
                    """
                )
            else:
                await send_group_msg(ws, room, "⚠️ رقم المبنى غير صحيح")
                
        except Exception as e:
            await send_group_msg(ws, room, "⚠️ استخدم: `هدم [رقم_المبنى]`")

async def complete_building(username, building_type, room, bot_username):
    """اكتمال بناء المبنى"""
    if username in CONSTRUCTORS:
        city = CONSTRUCTORS[username]
        
        # البحث عن المبنى قيد الإنشاء
        for i, building in enumerate(city.buildings):
            if building["type"] == building_type and building["status"] == "under_construction":
                await asyncio.sleep(building["build_time"])
                
                if username in CONSTRUCTORS:  # التحقق من أن المدينة لا تزال موجودة
                    city.buildings[i]["status"] = "completed"
                    
                    # إرسال إشعار الاكتمال
                    ws = get_ws_for_bot(bot_username)
                    if ws:
                        building_info = CONSTRUCTION_GAME["buildings"][building_type]
                        
                        await send_group_msg(ws, room,
                            f"""
🎊━━━━━━━━━━━━━━━━━━🎊
   **اكتمال البناء!** 🏆
   
   👑 العمدة: @{username}
   🏗️ المبنى: {building_info['name']}
   ✅ الحالة: مكتمل وجاهز للعمل
   📈 الدخل: {building_info['income']}/ساعة
   👷 العمال المطلوبين: {building_info['workers']}
   
   🎉 مبروك على المبنى الجديد!
🎊━━━━━━━━━━━━━━━━━━🎊
                            """
                        )
                break



# أضف في الثوابت
class VirtualChef:
    def __init__(self, name):
        self.name = name
        self.level = "beginner"
        self.money = 500
        self.inventory = {}
        self.orders = []
        self.experience = 0
        self.recipes_unlocked = ["pizza", "burger"]
        
    def buy_ingredient(self, ingredient, quantity=1):
        if ingredient not in COOKING_GAME["ingredients"]:
            return False, "المكون غير موجود"
        
        ingredient_info = COOKING_GAME["ingredients"][ingredient]
        total_cost = ingredient_info["price"] * quantity
        
        if self.money < total_cost:
            return False, "رصيدك غير كافي"
        
        self.money -= total_cost
        
        if ingredient in self.inventory:
            self.inventory[ingredient] += quantity
        else:
            self.inventory[ingredient] = quantity
        
        return True, f"تم شراء {quantity}x {ingredient_info['name']}"
    
    def cook_recipe(self, recipe_name):
        if recipe_name not in self.recipes_unlocked:
            return False, "الوصفة غير متاحة لك"
        
        if recipe_name not in COOKING_GAME["recipes"]:
            return False, "الوصفة غير موجودة"
        
        recipe = COOKING_GAME["recipes"][recipe_name]
        
        # التحقق من المكونات
        for ingredient in recipe["ingredients"]:
            if ingredient not in self.inventory or self.inventory[ingredient] < 1:
                return False, f"ينقصك {COOKING_GAME['ingredients'][ingredient]['name']}"
        
        # استخدام المكونات
        for ingredient in recipe["ingredients"]:
            self.inventory[ingredient] -= 1
            if self.inventory[ingredient] == 0:
                del self.inventory[ingredient]
        
        # حساب فرصة النجاح
        success_rate = COOKING_GAME["cooking_levels"][self.level]["success_rate"]
        is_success = random.randint(1, 100) <= success_rate
        
        if is_success:
            # نجاح
            multiplier = COOKING_GAME["cooking_levels"][self.level]["multiplier"]
            earnings = int(recipe["price"] * multiplier)
            self.money += earnings
            self.experience += 10
            
            # تحقق من ترقية المستوى
            if self.experience >= 100 and self.level == "beginner":
                self.level = "intermediate"
                self.recipes_unlocked.append("sushi")
            elif self.experience >= 250 and self.level == "intermediate":
                self.level = "expert"
                self.recipes_unlocked.append("cake")
            elif self.experience >= 500 and self.level == "expert":
                self.level = "master"
                self.recipes_unlocked.append("pasta")
            
            return True, f"نجاح! {recipe['name']} بـ {earnings} 💰"
        else:
            # فشل
            self.experience += 5
            return False, f"فشل في تحضير {recipe['name']} 😢"

# أضف قاموس ترجمة المكونات
INGREDIENT_TRANSLATION = {
    "عجينة": "dough",
    "جبن": "cheese",
    "طماطم": "tomato",
    "خبز": "bread",
    "لحم": "meat",
    "خس": "lettuce",
    "أرز": "rice",
    "سمك": "fish",
    "أعشاب بحر": "seaweed",
    "طحين": "flour",
    "بيض": "eggs",
    "سكر": "sugar",
    "معكرونة": "pasta",
    "صلصة": "sauce",
    "dough": "عجينة",
    "cheese": "جبن",
    "tomato": "طماطم",
    "bread": "خبز",
    "meat": "لحم",
    "lettuce": "خس",
    "rice": "أرز",
    "fish": "سمك",
    "seaweed": "أعشاب بحر",
    "flour": "طحين",
    "eggs": "بيض",
    "sugar": "سكر",
    "pasta": "معكرونة",
    "sauce": "صلصة"
}

# أضف ترجمة الوصفات
RECIPE_TRANSLATION = {
    "بيتزا": "pizza",
    "برجر": "burger",
    "سوشي": "sushi",
    "كيك": "cake",
    "باستا": "pasta",
    "pizza": "بيتزا",
    "burger": "برجر",
    "sushi": "سوشي",
    "cake": "كيك",
    "pasta": "باستا"
}

# عدّل دالة handle_cooking_game
async def handle_cooking_game(ws, data, bot_username, is_silent):
    """لعبة الطبخ والمطاعم"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # إرسال صورة الطبخ أولاً
    await send_game_image(ws, room, "cooking", "")
    await asyncio.sleep(1)
    
    # تهيئة الشيف
    if frm not in COOKS:
        COOKS[frm] = VirtualChef(frm)
    
    chef = COOKS[frm]
    
    # عرض المطبخ
    if msg == "مطبخي":
        kitchen_status = f"""
👨‍🍳━━━━━━━━━━━━━━━━━━👨‍🍳
   **مطبخ الشيف @{frm}** 🍳
   
   📊 المستوى: {chef.level}
   ⭐ الخبرة: {chef.experience}
   💰 الرصيد: {chef.money} نقطة
   
   🧺 **المخزون:**
"""
        if chef.inventory:
            for ingredient, quantity in chef.inventory.items():
                ingredient_name = INGREDIENT_TRANSLATION.get(ingredient, ingredient)
                kitchen_status += f"   • {ingredient_name}: {quantity}\n"
        else:
            kitchen_status += "   المخزون فارغ\n"
        
        kitchen_status += f"""
📜 **الوصفات المتاحة:**
"""
        for recipe_name in chef.recipes_unlocked:
            recipe = COOKING_GAME["recipes"][recipe_name]
            recipe_name_ar = RECIPE_TRANSLATION.get(recipe_name, recipe_name)
            kitchen_status += f"   • {recipe_name_ar} - ⏰ {recipe['time']}ث | 💰 {recipe['price']}\n"
        
        kitchen_status += f"""
👨‍🍳━━━━━━━━━━━━━━━━━━👨‍🍳
   **الأوامر:**
   • `اشتري [اسم_المكون] [الكمية]` - شراء مكونات
   • `اطبخ [اسم_الوصفة]` - تحضير وجبة
   • `وصفات` - عرض جميع الوصفات
   • `مكونات` - عرض جميع المكونات
👨‍🍳━━━━━━━━━━━━━━━━━━👨‍🍳
        """
        
        await send_group_msg(ws, room, kitchen_status)
    
    # شراء مكونات
    elif msg.startswith("اشتري "):
        try:
            parts = msg.split(" ")
            if len(parts) >= 2:
                ingredient_name_ar = parts[1].strip()
                quantity = int(parts[2].strip()) if len(parts) >= 3 else 1
                
                # ترجمة اسم المكون
                ingredient_type = None
                for eng, ar in INGREDIENT_TRANSLATION.items():
                    if ar == ingredient_name_ar:
                        ingredient_type = eng
                        break
                
                if not ingredient_type:
                    ingredient_type = ingredient_name_ar.lower()
                
                print(f"🛒 محاولة شراء: {ingredient_name_ar} -> {ingredient_type}")
                
                if ingredient_type not in COOKING_GAME["ingredients"]:
                    await send_group_msg(ws, room,
                        f"⚠️ اسم المكون غير موجود!\n"
                        f"بعض المكونات المتاحة:\n"
                        f"• عجينة\n• جبن\n• طماطم\n• خبز\n• لحم\n• أرز"
                    )
                    return
                
                success, message = chef.buy_ingredient(ingredient_type, quantity)
                
                if success:
                    ingredient_info = COOKING_GAME["ingredients"][ingredient_type]
                    ingredient_display = INGREDIENT_TRANSLATION.get(ingredient_type, ingredient_type)
                    
                    await send_group_msg(ws, room,
                        f"""
🛒━━━━━━━━━━━━━━━━━━🛒
   **شراء ناجح!** ✅
   
   👨‍🍳 الشيف: @{frm}
   🛒 المنتج: {ingredient_display}
   📦 الكمية: {quantity}
   💰 السعر: {ingredient_info['price'] * quantity}
   💵 الرصيد المتبقي: {chef.money}
   
   🥬 أضيفت للمخزون!
🛒━━━━━━━━━━━━━━━━━━🛒
                        """
                    )
                else:
                    await send_group_msg(ws, room, f"⚠️ {message}")
            else:
                await send_group_msg(ws, room, 
                    "⚠️ استخدم: `اشتري [اسم_المكون] [الكمية]`\n"
                    "مثال: اشتري عجينة 5"
                )
                
        except Exception as e:
            print(f"❌ خطأ في الشراء: {str(e)}")
            await send_group_msg(ws, room, "⚠️ خطأ في الشراء")
    
    # تحضير وجبة
    elif msg.startswith("اطبخ "):
        try:
            recipe_name_ar = msg.split(" ")[1].strip()
            
            # ترجمة اسم الوصفة
            recipe_type = None
            for eng, ar in RECIPE_TRANSLATION.items():
                if ar == recipe_name_ar:
                    recipe_type = eng
                    break
            
            if not recipe_type:
                recipe_type = recipe_name_ar.lower()
            
            print(f"🍳 محاولة طبخ: {recipe_name_ar} -> {recipe_type}")
            
            if recipe_type not in COOKING_GAME["recipes"]:
                await send_group_msg(ws, room,
                    f"⚠️ اسم الوصفة غير موجود!\n"
                    f"الوصفات المتاحة:\n"
                    f"• بيتزا\n• برجر\n• سوشي\n• كيك\n• باستا"
                )
                return
            
            # إرسال رسالة التحضير
            recipe_display = RECIPE_TRANSLATION.get(recipe_type, recipe_type)
            await send_group_msg(ws, room, f"👨‍🍳 @{frm} يبدأ في تحضير {recipe_display}...")
            await asyncio.sleep(2)
            
            success, message = chef.cook_recipe(recipe_type)
            
            if success:
                recipe = COOKING_GAME["recipes"][recipe_type]
                
                await send_group_msg(ws, room,
                    f"""
🎉━━━━━━━━━━━━━━━━━━🎉
   **تحضير ناجح!** 🍽️
   
   👨‍🍳 الشيف: @{frm}
   🍳 الوجبة: {recipe_display}
   💰 الربح: {message.split(' ')[-2]} نقطة
   ⭐ الخبرة: +10
   
   {get_cooking_compliment(chef.level)}
🎉━━━━━━━━━━━━━━━━━━🎉
                    """
                )
            else:
                if "فشل" in message:
                    await send_group_msg(ws, room,
                        f"""
😢━━━━━━━━━━━━━━━━━━😢
   **تحضير فاشل** 💔
   
   👨‍🍳 الشيف: @{frm}
   🍳 الوجبة: {recipe_display}
   
   {message}
   
   💪 لا تستسلم!
😢━━━━━━━━━━━━━━━━━━😢
                        """
                    )
                else:
                    await send_group_msg(ws, room, f"⚠️ {message}")
                
        except Exception as e:
            print(f"❌ خطأ في الطبخ: {str(e)}")
            await send_group_msg(ws, room,
                f"⚠️ استخدم: `اطبخ [اسم_الوصفة]`\n"
                f"الوصفات: بيتزا، برجر، سوشي، كيك، باستا"
            )
    
    # عرض الوصفات
    elif msg == "وصفات":
        recipes_list = f"""
📜━━━━━━━━━━━━━━━━━━📜
   **جميع الوصفات** 📋
   
"""
        for recipe_name, recipe_info in COOKING_GAME["recipes"].items():
            recipe_name_ar = RECIPE_TRANSLATION.get(recipe_name, recipe_name)
            
            # ترجمة المكونات
            ingredients_ar = []
            for ing in recipe_info["ingredients"]:
                ingredients_ar.append(INGREDIENT_TRANSLATION.get(ing, ing))
            
            recipes_list += f"""
🍳 **{recipe_name_ar}**
   💰 السعر: {recipe_info['price']} نقطة
   ⏰ الوقت: {recipe_info['time']} ثانية
   🛒 المكونات: {', '.join(ingredients_ar)}
"""
        
        recipes_list += "📜━━━━━━━━━━━━━━━━━━📜"
        await send_group_msg(ws, room, recipes_list)
    
    # عرض المكونات
    elif msg == "مكونات":
        ingredients_list = f"""
🧺━━━━━━━━━━━━━━━━━━🧺
   **جميع المكونات** 🛒
   
"""
        for ing_name, ing_info in COOKING_GAME["ingredients"].items():
            ing_name_ar = INGREDIENT_TRANSLATION.get(ing_name, ing_name)
            ingredients_list += f"   • {ing_name_ar}: {ing_info['price']} نقطة\n"
        
        ingredients_list += "🧺━━━━━━━━━━━━━━━━━━🧺"
        await send_group_msg(ws, room, ingredients_list)

def get_cooking_compliment(level):
    """إرجاع مجاملة حسب مستوى الطبخ"""
    compliments = {
        "beginner": "👶 بداية رائعة للمبتدئين!",
        "intermediate": "👍 مهاراتك تتحسن!",
        "expert": "👨‍🍳 أنت شيف محترف!",
        "master": "🌟 شيف أسطوري! مطعمك سيصبح الأفضل!"
    }
    return compliments.get(level, "🍽️ وجبة لذيذة!")

# ============== الألعاب المحترفة ==============

# 1. نظام بطولات الروليت المتقدم
class RouletteChampionship:
    def __init__(self):
        self.tournaments = {}  # {room: tournament_data}
        self.players_stats = {}  # {username: stats}
    
    async def start_roulette_championship(self, ws, room, bot_username, frm):
        """بدء بطولة روليت محترفة"""
        if room in self.tournaments:
            await send_group_msg(ws, room, "⚔️ بطولة الروليت جارية بالفعل!")
            return
        
        tournament_id = f"roulette_{int(time.time())}"
        self.tournaments[room] = {
            'id': tournament_id,
            'creator': frm,
            'players': [frm],
            'rounds': [],
            'prize_pool': 5000,
            'entry_fee': 500,
            'current_round': 1,
            'status': 'registration',
            'start_time': time.time()
        }
        
        await send_group_msg(ws, room,
            f"""
🏆 **بطولة الروليت المحترفة** 🏆

🎮 *معلومات البطولة:*
├─ 🏅 المنظم: @{frm}
├─ 💰 جائزة البطولة: 5,000 نقطة
├─ 🎟️ رسوم المشاركة: 500 نقطة
├─ 👥 الحد الأدنى: 4 لاعبين
└─ ⏰ وقت التسجيل: 3 دقائق

🎯 *القواعد:*
• 3 جولات إقصائية
• كل لاعب لديه 3 محاولات
• أعلى مجموع يفوز
• تعادل: جولة سودن ديث

📝 *للانضمام:*
اكتب `انضم روليت`

💰 *الجوائز:*
🥇 الفائز: 3,000 نقطة
🥈 الثاني: 1,500 نقطة
🥉 الثالث: 500 نقطة
            """
        )
        
        # بدء العد التنازلي للتسجيل
        asyncio.create_task(self.tournament_registration_countdown(ws, room, bot_username, tournament_id))
    
    async def tournament_registration_countdown(self, ws, room, bot_username, tournament_id):
        """العد التنازلي للتسجيل"""
        await asyncio.sleep(180)  # 3 دقائق
        
        if room in self.tournaments and self.tournaments[room]['id'] == tournament_id:
            tournament = self.tournaments[room]
            
            if len(tournament['players']) >= 4:
                await self.start_tournament_rounds(ws, room, bot_username)
            else:
                await send_group_msg(ws, room,
                    f"❌ **تم إلغاء البطولة!**\n"
                    f"📉 عدد المشاركين غير كافي\n"
                    f"👤 المطلوب: 4 لاعبين\n"
                    f"👥 المتوفر: {len(tournament['players'])} لاعبين\n\n"
                    f"💸 تم إعادة رسوم المشاركة للجميع"
                )
                
                # إعادة النقاط للاعبين
                for player in tournament['players']:
                    update_user_points(player, 500, "roulette_refund")
                
                del self.tournaments[room]

# 2. لعبة الروليت الاستراتيجية المتقدمة
class StrategicRoulette:
    def __init__(self):
        self.active_games = {}  # {room: game_data}
        self.player_strategies = {}  # {username: strategy}
    
    async def start_strategic_roulette(self, ws, room, bot_username, frm, bet_amount):
        """بدء لعبة روليت استراتيجية"""
        current_points = get_user_points(frm)
        
        if bet_amount < 100:
            await send_group_msg(ws, room, "💰 الحد الأدنى للرهان: 100 نقطة")
            return
        
        if current_points < bet_amount:
            await send_group_msg(ws, room,
                f"💸 رصيدك غير كافي!\n"
                f"📊 لديك: {current_points:,} نقطة\n"
                f"🎰 المطلوب: {bet_amount:,} نقطة"
            )
            return
        
        # خصم الرهان
        update_user_points(frm, -bet_amount, "strategic_roulette")
        
        game_id = f"strat_roulette_{int(time.time())}"
        self.active_games[room] = {
            'id': game_id,
            'player': frm,
            'bet': bet_amount,
            'rounds': [],
            'multipliers': [],
            'total_winnings': 0,
            'current_risk': 1,
            'strategy': None,
            'status': 'active'
        }
        
        await send_group_msg(ws, room,
            f"""
🎰 **الروليت الاستراتيجي المتقدم** 🎰

👤 اللاعب: @{frm}
💰 الرهان: {bet_amount:,} نقطة
🎯 الرصيد المتبقي: {get_user_points(frm):,} نقطة

📊 **استراتيجيات اللعب:**
1️⃣ `آمن` - ربح ×2 (70% نجاح)
2️⃣ `متوسط` - ربح ×3 (50% نجاح) 
3️⃣ `مجازف` - ربح ×5 (30% نجاح)
4️⃣ `جنوني` - ربح ×10 (15% نجاح)

⚡ **مضاعفات خاصة:**
• 🔥 حار: ×1.5 للجولة القادمة
• ❄️ بارد: فرصة إضافية
• 🍀 محظوظ: ×2 للمضاعف
• ⚡ سريع: تخطي الجولة بربح

🎮 **كيف تلعب:**
اكتب `روليت [استراتيجية]` للبدء
مثال: `روليت متوسط`
            """
        )

# 3. لعبة الروليت الجماعية
class MultiplayerRoulette:
    def __init__(self):
        self.group_games = {}  # {room: game_data}
        self.pot_history = {}  # {room: pot_history}
    
    async def start_multiplayer_roulette(self, ws, room, bot_username, frm, pot_size):
        """بدء لعبة روليت جماعية"""
        min_pot = 1000
        max_pot = 10000
        
        if pot_size < min_pot or pot_size > max_pot:
            await send_group_msg(ws, room,
                f"⚖️ حجم البوت يجب أن يكون بين:\n"
                f"📊 الأدنى: {min_pot:,} نقطة\n"
                f"📈 الأعلى: {max_pot:,} نقطة"
            )
            return
        
        game_id = f"multi_roulette_{int(time.time())}"
        self.group_games[room] = {
            'id': game_id,
            'creator': frm,
            'pot_size': pot_size,
            'current_pot': 0,
            'players': {},
            'round_number': 1,
            'status': 'waiting',
            'jackpot': pot_size * 5,
            'special_bonuses': {
                'lucky_7': pot_size * 2,
                'triple_6': pot_size * 3,
                'royal_flush': pot_size * 10
            }
        }
        
        await send_group_msg(ws, room,
            f"""
🎪 **روليت القاعة الجماعية** 🎪

🏦 حجم البوت: {pot_size:,} نقطة
🎰 الجائزة الكبرى: {(pot_size * 5):,} نقطة
👤 المنظم: @{frm}

🎯 **قواعد اللعبة:**
• كل لاعب يختار رقم من 1-36
• الدور يدور تلقائياً كل 30 ثانية
• آخر متبقي يفوز بالبوت
• يمكنك الخروج بأرباحك في أي وقت

💰 **جوائز خاصة:**
• 7️⃣ سبعة محظوظ: ×2 البوت
• 6️⃣ ثلاث سداسيات: ×3 البوت  
• 👑 رويال فلاش: ×10 البوت

📊 **مستويات الخطر:**
🔵 آمن: خسارة 25% فقط
🟡 متوسط: خسارة 50%
🔴 عالي: خسارة 100%
⚫ خطير: خسارة 200%

👥 **للانضمام:**
اكتب `دخول [رقم] [مستوى خطر]`
مثال: `دخول 17 متوسط`
            """
        )
        
        # بدء الجولة الأولى بعد 60 ثانية
        asyncio.create_task(self.start_first_round(ws, room, bot_username, game_id))

# 4. لعبة الروليت البنكية
class BankRoulette:
    def __init__(self):
        self.bank_games = {}  # {room: bank_data}
        self.investors = {}  # {username: investment}
    
    async def start_bank_roulette(self, ws, room, bot_username, frm, investment):
        """بدء لعبة روليت بنكية استثمارية"""
        min_investment = 500
        max_investment = 5000
        
        if investment < min_investment or investment > max_investment:
            await send_group_msg(ws, room,
                f"🏦 الاستثمار يجب أن يكون بين:\n"
                f"💸 الحد الأدنى: {min_investment:,} نقطة\n"
                f"💰 الحد الأقصى: {max_investment:,} نقطة"
            )
            return
        
        current_points = get_user_points(frm)
        if current_points < investment:
            await send_group_msg(ws, room,
                f"💳 رصيدك غير كافي!\n"
                f"📈 لديك: {current_points:,} نقطة\n"
                f"🏦 المطلوب: {investment:,} نقطة"
            )
            return
        
        # خصم الاستثمار
        update_user_points(frm, -investment, "bank_roulette_invest")
        
        bank_id = f"bank_roulette_{int(time.time())}"
        self.bank_games[room] = {
            'id': bank_id,
            'banker': frm,
            'total_capital': investment,
            'investors': {frm: investment},
            'daily_yield': 5,  # 5% يومياً
            'risk_level': 'low',
            'insurance': investment * 0.1,
            'loans': {},
            'status': 'active',
            'last_payout': time.time()
        }
        
        await send_group_msg(ws, room,
            f"""
🏛️ **بنك الروليت الاستثماري** 🏛️

👨‍💼 البنك: @{frm}
💼 رأس المال: {investment:,} نقطة
📈 العائد اليومي: 5%
🛡️ تأمين: {(investment * 0.1):,} نقطة

📊 **خيارات الاستثمار:**
1️⃣ **وديعة آمنة**
   ├─ العائد: 3% يومياً
   ├─ الخسارة: 0%
   └─ السحب: في أي وقت

2️⃣ **استثمار متوسط**
   ├─ العائد: 7% يومياً  
   ├─ الخسارة: 25%
   └─ السحب: بعد 24 ساعة

3️⃣ **استثمار عالي المخاطرة**
   ├─ العائد: 15% يومياً
   ├─ الخسارة: 50%
   └─ السحب: بعد 48 ساعة

4️⃣ **قرض بنكي**
   ├─ المبلغ: حتى 5000 نقطة
   ├─ الفائدة: 10% يومياً
   └─ السداد: خلال 3 أيام

💹 **تقلبات السوق:**
📈 صعود: +20% للعائد
📉 هبوط: -10% للعائد
⚡ أزمة: خسارة 30%
🍀 انتعاش: +40% للعائد

👥 **للاستثمار:**
اكتب `استثمار [نوع] [مبلغ]`
مثال: `استثمار متوسط 1000`
            """
        )
        
        # بدء نظام توزيع الأرباح
        asyncio.create_task(self.daily_dividend_payout(ws, room, bot_username, bank_id))

# 5. لعبة الروليت التنافسية (PVP)
class CompetitiveRoulette:
    def __init__(self):
        self.pvp_matches = {}  # {match_id: match_data}
        self.leaderboard = {}  # {username: rating}
        self.tournament_brackets = {}  # {tournament_id: bracket}
    
    async def start_pvp_roulette(self, ws, room, bot_username, frm, opponent, wager):
        """بدء مباراة PVP في الروليت"""
        if frm == opponent:
            await send_group_msg(ws, room, "⚠️ لا يمكنك تحدي نفسك!")
            return
        
        # التحقق من رصيد كلا اللاعبين
        player_points = get_user_points(frm)
        opponent_points = get_user_points(opponent)
        
        if player_points < wager:
            await send_group_msg(ws, room,
                f"💸 رصيدك غير كافي!\n"
                f"👤 @{frm}: {player_points:,} نقطة\n"
                f"🎰 المطلوب: {wager:,} نقطة"
            )
            return
        
        if opponent_points < wager:
            await send_group_msg(ws, room,
                f"💸 رصيد الخصم غير كافي!\n"
                f"👤 @{opponent}: {opponent_points:,} نقطة\n"
                f"🎰 المطلوب: {wager:,} نقطة"
            )
            return
        
        # خصم الرهان من كلا اللاعبين
        update_user_points(frm, -wager, "pvp_roulette_bet")
        update_user_points(opponent, -wager, "pvp_roulette_bet")
        
        match_id = f"pvp_roulette_{int(time.time())}"
        self.pvp_matches[match_id] = {
            'player1': frm,
            'player2': opponent,
            'wager': wager,
            'total_pot': wager * 2,
            'rounds': [],
            'player1_score': 0,
            'player2_score': 0,
            'current_round': 1,
            'status': 'active',
            'room': room,
            'bot': bot_username
        }
        
        await send_group_msg(ws, room,
            f"""
⚔️ **مباراة الروليت التنافسية** ⚔️

🎮 **المتنافسان:**
🏆 @{frm} 🆚 @{opponent}

💰 **الرهان:**
├─ كل لاعب: {wager:,} نقطة
└─ البوت الكلي: {(wager * 2):,} نقطة

🎯 **نظام النقاط:**
• كل جولة: 3 محاولات لكل لاعب
• أعلى نتيجة: 3 نقاط
• نتيجة متوسطة: 2 نقطة
• نتيجة منخفضة: 1 نقطة
• التعادل: جولة إضافية

🏅 **الشروط:**
• أول من يصل 7 نقاط يفوز
• المباراة: 5 جولات كحد أقصى
• الفائز يحصل على 80% من البوت
• الخاسر يحصل على 20% من البوت

🎰 **مهارات خاصة:**
✨ **تركيز:** +50% فرصة للرقم الأعلى
🎯 **دقة:** ربح ×2 إذا كان الرقم بين 4-5
⚡ **سرعة:** تخطي جولة الخصم
🛡️ **دفاع:** تقليل خسارة الجولة 50%

🎮 **لبدء المباراة:**
اكتب `بدء` للموافقة على القواعد
            """
        )
        
        # إرسال طلب تأكيد للخصم
        opponent_ws = get_ws_for_bot(bot_username)
        if opponent_ws:
            await send_group_msg(opponent_ws, room,
                f"🎯 **تحدي روليت!** 🎯\n\n"
                f"⚔️ @{frm} يتحداك في مباراة روليت!\n"
                f"💰 الرهان: {wager:,} نقطة\n"
                f"🏆 البوت: {(wager * 2):,} نقطة\n\n"
                f"📝 **للرد على التحدي:**\n"
                f"اكتب `قبول` للموافقة\n"
                f"اكتب `رفض` للرفض"
            )

# ============== نظام إدارة الألعاب ==============

ROULETTE_SYSTEM = {
    "championship": RouletteChampionship(),
    "strategic": StrategicRoulette(),
    "multiplayer": MultiplayerRoulette(),
    "bank": BankRoulette(),
    "competitive": CompetitiveRoulette()
}

async def handle_professional_roulette_commands(ws, data, bot_username, is_silent):
    """معالجة أوامر الروليت المحترفة"""
    if is_silent:
        return
    
    msg = data.get(MSG_BODY, '').strip().lower()
    frm = data.get(MSG_FROM, '')
    room = data.get('room', '')
    
    # 1. بطولة الروليت
    if msg == "بطولة روليت":
        await ROULETTE_SYSTEM["championship"].start_roulette_championship(ws, room, bot_username, frm)
    
    # 2. الروليت الاستراتيجي
    elif msg.startswith("روليت استراتيجي "):
        try:
            bet_amount = int(msg.split(" ")[2])
            await ROULETTE_SYSTEM["strategic"].start_strategic_roulette(ws, room, bot_username, frm, bet_amount)
        except:
            await send_group_msg(ws, room, "📝 استخدم: روليت استراتيجي [المبلغ]")
    
    # 3. الروليت الجماعي
    elif msg.startswith("روليت جماعي "):
        try:
            pot_size = int(msg.split(" ")[2])
            await ROULETTE_SYSTEM["multiplayer"].start_multiplayer_roulette(ws, room, bot_username, frm, pot_size)
        except:
            await send_group_msg(ws, room, "📝 استخدم: روليت جماعي [حجم البوت]")
    
    # 4. بنك الروليت
    elif msg.startswith("بنك روليت "):
        try:
            investment = int(msg.split(" ")[2])
            await ROULETTE_SYSTEM["bank"].start_bank_roulette(ws, room, bot_username, frm, investment)
        except:
            await send_group_msg(ws, room, "📝 استخدم: بنك روليت [مبلغ الاستثمار]")
    
    # 5. تحدى روليت
    elif msg.startswith("تحدى @"):
        try:
            parts = msg.split(" ")
            opponent = parts[0].replace("تحدى@", "").replace("@", "")
            wager = int(parts[1]) if len(parts) > 1 else 500
            
            await ROULETTE_SYSTEM["competitive"].start_pvp_roulette(ws, room, bot_username, frm, opponent, wager)
        except:
            await send_group_msg(ws, room, "📝 استخدم: تحدى@اسم_اللاعب [الرهان]")

# إضافة الأوامر الجديدة إلى قائمة المساعدة
async def update_help_commands():
    """تحديث أوامر المساعدة بالألعاب الجديدة"""
    help_text = """
🎰 **الألعاب المحترفة الجديدة** 🎰

🏆 **بطولة الرول��ت:**
├─ `بطولة روليت` - بدء بطولة احترافية
├─ `انضم روليت` - الانضمام للبطولة
└─ `ترتيب البطولة` - عرض الترتيب

🎯 **الروليت الاستراتيجي:**
├─ `روليت استراتيجي [المبلغ]` - بدء لعبة استراتيجية
├─ `روليت آمن` - استراتيجية آمنة (×2)
├─ `روليت متوسط` - استراتيجية متوسطة (×3)
├─ `روليت مجازف` - استراتيجية خطيرة (×5)
└─ `روليت جنوني` - استراتيجية مجنونة (×10)

👥 **الروليت الجماعي:**
├─ `روليت جماعي [البوت]` - إنشاء غرفة جماعية
├─ `دخول [رقم] [مستوى]` - الانضمام للعبة
└─ `سحب [المبلغ]` - سحب الأرباح

🏦 **بنك الروليت:**
├─ `بنك روليت [الاستثمار]` - إنشاء بنك استثماري
├─ `استثمار [نوع] [مبلغ]` - الاستثمار في البنك
├─ `سحب استثمار` - سحب الاستثمار
└─ `قرض [المبلغ]` - الحصول على قرض

⚔️ **الروليت التنافسي:**
├─ `تحدى@الخصم [الرهان]` - تحدي لاعب
├─ `قبول` - قبول التحدي
├─ `رفض` - رفض التحدي
└─ `تسليم` - التسليم والخروج

📊 **إحصائيات:**
├─ `تصنيف روليت` - تصنيفك في الروليت
├─ `إحصائيات روليت` - إحصائياتك الكاملة
└─ `أفضل اللاعبين` - قائمة المتصدرين
    """
    
    # يمكنك إضافة هذا النص لأمر المساعدة الرئيسي
    return help_text


async def cleanup_duplicate_bots():
    """تنظيف أي تشغيل مزدوج للبوتات"""
    for bot_username in list(conn_manager.bot_connections.keys()):
        await conn_manager.close_bot_connection(bot_username)
    print("🧹 تم تنظيف الاتصالات القديمة")


async def main_bot_start():
    """تشغيل النظام مع اتصالات منفصلة"""
    print("🚀 بدء تشغيل النظام مع اتصالات منفصلة...")
    
    # ========== تحميل جميع البيانات ==========
    print("📂 جاري تحميل البيانات...")


    # **تعديل مهم**: استدعاء restore_sub_bots بدون تشغيل
    await restore_sub_bots()  # الآن هذه الدالة لا تشغل البوتات
    await cleanup_duplicate_bots()


    cleanup_expired_tweets()
    await restore_sub_bots()
    load_real_estate_data()
    load_protection_settings()  # إعدادات الحماية
    # أضف هذا السطر مع باقي المهام
    asyncio.create_task(verify_all_connections())
    load_gifts_data()
    load_skills_data()
    load_achievements_data()
    load_game_control()  # إعدادات التحكم في الألعاب
    load_difference_games()
    load_jobs_data()
    load_custom_replies()
    load_welcome_messages()
    load_room_masters()
    print("✅ تم تحميل جميع البيانات")
    
    # ========== بدء الأنظمة المساعدة (مهام مستقلة) ==========
    print("🔄 بدء الأنظمة المساعدة...")
    
    # الأنظمة الأساسية
    asyncio.create_task(start_treasure_system())
    asyncio.create_task(auto_save_real_estate())

    
    # استخدام نظام المراقبة الجديد بدلاً من القديم
    asyncio.create_task(monitor_bots_with_conn_manager())
    asyncio.create_task(cleanup_stale_connections())
    asyncio.create_task(monitor_main_bot_health())

    asyncio.create_task(cleanup_music_cache())
    asyncio.create_task(start_dragon_spawn_system())
    asyncio.create_task(auto_refill_energy())
    asyncio.create_task(memory_cleaner())
    asyncio.create_task(cleanup_old_difference_games())
    
    # أنظمة التحديث الدوري
    async def periodic_updates():
        """تحديثات دورية للنظام"""
        while True:
            await asyncio.sleep(60)
            active_bots_count = len(conn_manager.bot_connections)
            print(f"📊 إحصائيات النظام:")
            print(f"   - بوتات نشطة: {active_bots_count}")
            print(f"   - بوت رئيسي: {'متصل' if conn_manager.main_bot_connection else 'منفصل'}")
            print(f"   - نظام الهدايا: {len(USER_GIFTS)} مستخدم")
            print(f"   - نظام المهارات: {len(USER_SKILLS)} مستخدم")
            print(f"   - الإنجازات: {len(USER_ACHIEVEMENTS)} مستخدم")
            print(f"   - رحلات الكنز: {len(ACTIVE_TREASURE_HUNTS)}")
            print(f"   - حجم الذاكرة: {len(MESSAGE_COUNTERS)} عداد")
    
    asyncio.create_task(periodic_updates())
    
    # ========== تشغيل البوتات الفرعية بشكل منفصل ==========
    print(f"🤖 تجهيز {len(SUB_BOTS)} بوت فرعي للعمل بشكل منفصل...")
    
    bot_tasks = []
    for bot_username, bot_data in SUB_BOTS.items():
        # العثور على أول غرفة للبوت
        rooms = list(bot_data.get('rooms', {}).keys())
        if rooms:
            initial_room = rooms[0]
            is_silent = bot_data.get('silent', False)
            
            # كل بوت في مهمة مستقلة
            task = asyncio.create_task(
                run_sub_bot(bot_username, bot_data['password'], initial_room, is_silent)
            )
            bot_tasks.append(task)
            print(f"   ✅ تجهيز بوت: {bot_username} (غرفة: {initial_room})")
            
            # تأخير بسيط بين البوتات لمنع التحميل الزائد
            await asyncio.sleep(2)
    
    print(f"✅ تم تجهيز {len(bot_tasks)} بوت فرعي")
    
    # ========== تشغيل البوت الرئيسي بشكل منفصل ==========
    print("👑 بدء تشغيل البوت الرئيسي (منفصل)...")
    main_bot_task = asyncio.create_task(run_main_bot_isolated())
    
    # ========== مراقبة وإعادة تشغيل البوتات المتوقفة ==========
    async def enhanced_bot_monitor():
        """مراقبة محسنة للبوتات مع إعادة تشغيل منفصلة"""
        while True:
            await asyncio.sleep(30)  # فحص كل 30 ثانية
            
            for bot_username, bot_data in list(SUB_BOTS.items()):
                # التحقق من اتصال البوت
                if not conn_manager.is_bot_connected(bot_username):
                    last_active = bot_data.get('last_active', 0)
                    current_time = time.time()
                    
                    # إذا كان البوت متوقف لأكثر من دقيقتين
                    if current_time - last_active > 120:
                        print(f"⚠️ [{bot_username}] غير متصل - محاولة إعادة تشغيل منفصلة")
                        
                        rooms = list(bot_data.get('rooms', {}).keys())
                        if rooms:
                            initial_room = rooms[0]
                            is_silent = bot_data.get('silent', False)
                            
                            # إعادة تشغيل البوت في مهمة منفصلة
                            asyncio.create_task(
                                run_sub_bot(bot_username, bot_data['password'], initial_room, is_silent)
                            )
                            
                            # تحديث وقت آخر نشاط
                            SUB_BOTS[bot_username]['last_active'] = current_time
                            save_bots_data()
                            
                            # تأخير بين إعادة تشغيل البوتات
                            await asyncio.sleep(5)
    
    asyncio.create_task(enhanced_bot_monitor())
    
    # ========== نظام النسخ الاحتياطي التلقائي ==========
    async def auto_backup_system():
        """نسخ احتياطي تلقائي للبيانات كل ساعة"""
        while True:
            await asyncio.sleep(3600)  # كل ساعة
            try:
                print("💾 جاري إنشاء نسخة احتياطية...")
                
                # حفظ جميع البيانات
                save_bots_data()
                save_real_estate_data()
                save_gifts_data()
                save_skills_data()
                save_achievements_data()
                save_jobs_data()
                save_custom_replies()
                save_welcome_messages()
                save_room_masters()
                
                print("✅ تم إنشاء النسخة الاحتياطية بنجاح")
            except Exception as e:
                print(f"❌ خطأ في النسخ الاحتياطي: {str(e)}")
    
    asyncio.create_task(auto_backup_system())
    
    # ========== نظام تنظيف الذاكرة المحسن ==========
    async def enhanced_memory_cleaner():
        """تنظيف الذاكرة من البيانات القديمة"""
        while True:
            await asyncio.sleep(1800)  # كل 30 دقيقة
            try:
                current_time = time.time()
                
                # تنظيف طلبات البروفايل القديمة
                if os.path.exists("profile_requests.json"):
                    with open("profile_requests.json", 'r', encoding='utf-8') as f:
                        requests = json.load(f)
                    
                    # حذف الطلبات الأقدم من ساعة
                    requests = [r for r in requests if current_time - r.get('timestamp', 0) < 3600]
                    
                    with open("profile_requests.json", 'w', encoding='utf-8') as f:
                        json.dump(requests[-50:], f, ensure_ascii=False, indent=2)
                
                # تنظيف ذاكرة البوتات المنقطعة
                for bot_username in list(conn_manager.bot_connections.keys()):
                    if bot_username not in SUB_BOTS:
                        await conn_manager.close_bot_connection(bot_username)
                
                print("🧹 تم تنظيف الذاكرة بنجاح")
                
            except Exception as e:
                print(f"❌ خطأ في تنظيف الذاكرة: {str(e)}")
    
    asyncio.create_task(enhanced_memory_cleaner())
    
    print("=" * 50)
    print("🎉 النظام جاهز للتشغيل مع اتصالات منفصلة!")
    print(f"📊 إجمالي البوتات: {len(SUB_BOTS)}")
    print("=" * 50)
    
    # ========== انتظار جميع المهام (لن تنتهي أبداً) ==========
    try:
        # انتظار البوت الرئيسي والبوتات الفرعية
        await asyncio.gather(main_bot_task, *bot_tasks)
    except KeyboardInterrupt:
        print("\n👋 تم إيقاف النظام بواسطة المستخدم")
    except Exception as e:
        print(f"❌ خطأ غير متوقع: {str(e)}")
        traceback.print_exc()
    
    print("❌ تجاوز الحد الأقصى لمحاولات الاتصال الرئيسية")
if __name__ == "__main__":
    try:
        asyncio.run(main_bot_start())
    except KeyboardInterrupt:
        print("\n👋 تم إيقاف النظام بواسطة المستخدم")
    except Exception as e:
        print(f"❌ خطأ غير متوقع: {str(e)}")
        traceback.print_exc()