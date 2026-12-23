# -*- coding: utf-8 -*-
# Runs the real bot against a fake IRC server and two fake Minecraft servers.
# Usage: python3 -m unittest discover tests

import json, os, socket, struct, subprocess, sys, tempfile, threading, time, unittest, zipfile

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

class Server(threading.Thread):
	def __init__(self):
		super().__init__(daemon=True)
		self.lines = []
		self.conn = None
		self.sock = socket.create_server(('127.0.0.1', 0))
		self.port = self.sock.getsockname()[1]
		self.start()

	def run(self):
		while True:
			try:
				self.conn, _ = self.sock.accept()
				self.serve(self.conn)
			except OSError:
				if self.sock.fileno() < 0:
					return

	def wait(self, text, timeout=6, start=0):
		end = time.time() + timeout
		while time.time() < end:
			for line in self.lines[start:]:
				if text in line:
					return line
			time.sleep(0.02)
		raise AssertionError(repr(text) + ' not in ' + repr(self.lines[start:]))

class IRC(Server):
	users = '@op flash other otherbot'
	def send(self, line):
		self.conn.sendall(line if isinstance(line, bytes) else (line + '\r\n').encode())

	def serve(self, conn):
		for raw in conn.makefile('rb'):
			line = raw.decode().rstrip('\r\n')
			self.lines.append(line)
			w = line.split(' ')
			if w[:2] == ['CAP', 'LS']:
				self.send(':irc CAP * LS :account-notify extended-join multi-prefix')
			elif w[:2] == ['CAP', 'REQ']:
				self.send(':irc CAP * ACK ' + line.split(' ', 2)[2] if ':' in line else ':irc CAP * ACK :' + line.split(' ', 2)[2])
			elif w[:2] == ['CAP', 'END']:
				self.send(':irc 001 bot :Hi')
				self.send(':irc 005 bot WHOX PREFIX=(ov)@+ CHANTYPES=# CHANMODES=b,k,l,imnpst :are supported')
			elif w[0] == 'JOIN':
				for chan in w[1].split(','):
					self.send(':bot!b@h JOIN ' + chan + ' * :Bot')
					self.send(':irc 353 bot = ' + chan + ' :bot ' + self.users)
					self.send(':irc 366 bot ' + chan + ' :End')
			elif w[0] == 'WHO':
				for nick, account in (('op', '0'), ('flash', 'FlashAcc'), ('other', 'OtherAcc')):
					self.send(':irc 354 bot 696 ' + nick + ' ' + account)

	def say(self, nick, chan, text):
		self.send(':' + nick + '!u@h PRIVMSG ' + chan + ' :' + text)

class RCON(Server):
	def serve(self, conn):
		f = conn.makefile('rb')
		while True:
			head = f.read(4)
			if len(head) < 4:
				return
			pkt = f.read(struct.unpack('<i', head)[0])
			id, type = struct.unpack('<ii', pkt[:8])
			cmd = pkt[8:-2].decode()
			self.lines.append(cmd)
			reply = ''
			if type == 3:
				id = id if cmd == 'secret' else -1
			elif cmd == 'list uuids':
				reply = 'There are 1 of a max of 20 players online: Steve (11111111-1111-1111-1111-111111111111)'
			elif cmd == 'list':
				reply = 'There are 1 of a max of 20 players online: Steve'
			elif cmd.startswith('whitelist'):
				reply = 'done: ' + cmd
			elif cmd == 'stop':
				conn.shutdown(socket.SHUT_RDWR)
				conn.close()
				return
			body = struct.pack('<ii', id, 2 if type == 3 else 0) + reply.encode() + b'\0\0'
			conn.sendall(struct.pack('<i', len(body)) + body)

CONFIG = '''<config><nofork />
<module name="irc" /><module name="minecraft" /><module name="relayirctominecraft" /><module name="relayminecrafttoirc" />
<module name="minecraftircwhitelist" /><module name="minecraftversion" /><module name="minecraftrestart" />
<logging><output type="stdout" level="DEBUG" /></logging>
<irc name="Net"><server host="127.0.0.1" port="%(irc)d" tls="false" /><user nick="bot" user="bot" gecos="Bot" />
<channel name="#paper" /><channel name="#neo" /><channel name="#shared" shared="true" /></irc>
%(servers)s</config>'''

SERVER = '''<minecraft name="%(n)s"><rcon host="127.0.0.1" port="%(port)d" password="secret" /><logreader file="%(log)s" type="%(type)s" /></minecraft>
<relayirctominecraft name="%(n)s"><irc name="Net"><channel name="#%(n)s" />%(extra)s</irc><minecraft name="%(n)s" /></relayirctominecraft>
<relayminecrafttoirc name="%(n)s"><irc name="Net"><channel name="#%(n)s" /></irc><minecraft name="%(n)s" /></relayminecrafttoirc>
<minecraftircwhitelist name="%(n)s"><irc name="Net"><channel name="#%(n)s" />%(extra)s%(admin)s</irc><minecraft name="%(n)s" /></minecraftircwhitelist>
<minecraftversion name="%(n)s"><irc name="Net"><channel name="#%(n)s" />%(extra)s</irc><minecraft name="%(n)s" jarfile="%(jar)s" checklatest="false" /></minecraftversion>
<minecraftrestart name="%(n)s"><irc name="Net"><channel name="#%(n)s" />%(extra)s%(admin)s</irc><minecraft name="%(n)s" delay="2" /></minecraftrestart>'''

class RelayBotTest(unittest.TestCase):
	@classmethod
	def setUpClass(cls):
		cls.dir = tempfile.TemporaryDirectory()
		cls.irc = IRC()
		cls.mc = {'paper': RCON(), 'neo': RCON()}
		servers = ''
		for name, admin in (('paper', ''), ('neo', '<admin account="flashacc" />')):
			log = os.path.join(cls.dir.name, name + '.log')
			jar = os.path.join(cls.dir.name, name + '.jar')
			open(log, 'w').close()
			with zipfile.ZipFile(jar, 'w') as z:
				z.writestr('version.json', json.dumps({'name': name + '-1.0'}))
			servers += SERVER % {'n': name, 'type': {'neo': 'neoforge'}.get(name, name), 'port': cls.mc[name].port, 'log': log, 'jar': jar, 'admin': admin, 'extra': '<channel name="#shared" />' if name == 'neo' else ''}
		cfg = os.path.join(cls.dir.name, 'config.xml')
		with open(cfg, 'w') as f:
			f.write(CONFIG % {'irc': cls.irc.port, 'servers': servers})
		cls.out = open(os.path.join(cls.dir.name, 'out'), 'w+')
		cls.bot = subprocess.Popen([sys.executable, '-W', 'ignore', 'run.py', '-f', '-c', cfg, '-p', os.path.join(cls.dir.name, 'pid')], cwd=ROOT, stdout=cls.out, stderr=subprocess.STDOUT)
		try:
			cls.irc.wait('WHO #neo')
			cls.irc.wait('WHO #shared')
			for name in cls.mc:
				cls.mc[name].wait('list uuids')
		except AssertionError:
			cls.bot.kill()
			cls.out.seek(0)
			print(cls.out.read()[-3000:])
			raise
		time.sleep(0.5)

	@classmethod
	def tearDownClass(cls):
		cls.bot.terminate()
		cls.bot.wait(10)
		cls.out.seek(0)
		out = cls.out.read()
		cls.out.close()
		cls.dir.cleanup()
		if 'Traceback' in out:
			raise AssertionError(out[out.index('Traceback') - 500:][:3000])

	def log(self, name, data):
		with open(os.path.join(self.dir.name, name + '.log'), 'ab') as f:
			f.write(data if isinstance(data, bytes) else (data + '\n').encode())

	def relayed(self, name, lines):
		start = len(self.irc.lines)
		for line in lines:
			self.log(name, line)
		self.log(name, '[12:00:00] [Server thread/INFO]' + (' [net.minecraft.server.MinecraftServer/]' if name == 'neo' else '') + ': <Steve> END')
		self.irc.wait('END', start=start)
		return [l.split(' :', 1)[1] for l in self.irc.lines[start:-1] if l.startswith('PRIVMSG #' + name + ' ')]

	def test_paper_log(self):
		t = '[12:00:00] [Server thread/INFO]: '
		self.assertEqual(self.relayed('paper', [
			t + '<Steve> hallo', '[12:00:00] [Async Chat Thread - #3/INFO]: <Steve> async', t + '[Not Secure] <Steve> onveilig',
			t + '[voicechat] Disconnecting client Steve', t + '[BlueMap] Loaded', t + '[Server] mededeling', t + '[Steve] say',
			t + 'System chat: Alex joined the game', t + 'Alex left the game', t + 'System chat: Alex was slain by Zombie',
			t + '<Steve> drowned', t + '<Steve> joined the game', t + 'Alex has made the advancement [Stone Age]',
			t + 'System chat: [IRC] <flash> geen lus', '\tat java.base/foo']),
			['<Steve> hallo', '<Steve> async', '<Steve> onveilig', '[Server] mededeling', '[Steve] say', 'Alex joined the game',
			'Alex left the game', 'Alex was slain by Zombie', '<Steve> drowned', '<Steve> joined the game', 'Alex has made the advancement [Stone Age]'])

	def test_neoforge_log(self):
		t = '[23Dec2026 23:17:37.801] [Server thread/INFO] '
		s = t + '[net.minecraft.server.MinecraftServer/]: '
		self.assertEqual(self.relayed('neo', [
			s + '<Steve> hallo', t + '[somemod/]: <Steve> nep', t + '[net.minecraft.world.entity.LivingEntity/]: Bob was slain by Zombie',
			s + 'Alex joined the game', s + 'Alex was slain by Zombie']),
			['<Steve> hallo', 'Alex joined the game', 'Alex was slain by Zombie'])

	def test_partial_lines(self):
		start = len(self.irc.lines)
		data = '[12:00:00] [Server thread/INFO]: <Steve> één stuk\n'.encode()
		self.log('paper', data[:43])
		time.sleep(0.8)
		self.log('paper', data[43:])
		self.irc.wait('<Steve> één stuk', start=start)

	def test_log_rotation(self):
		start = len(self.irc.lines)
		path = os.path.join(self.dir.name, 'neo.log')
		line = '[t] [Server thread/INFO] [net.minecraft.server.MinecraftServer/]: <Steve> '
		self.log('neo', line + 'voor')
		os.rename(path, path + '.1')
		time.sleep(0.8)
		self.log('neo', line + 'nieuw')
		self.irc.wait('<Steve> nieuw', start=start)
		self.log('neo', line + 'daarna')
		self.irc.wait('<Steve> daarna', start=start)
		self.assertEqual([l.split('> ')[1] for l in self.irc.lines[start:] if '<Steve>' in l], ['voor', 'nieuw', 'daarna'])

	def test_irc_to_minecraft(self):
		mc = self.mc['paper']
		start, neo = len(mc.lines), len(self.mc['neo'].lines)
		self.irc.send(b':flash!u@h PRIVMSG #Paper :caf\xe9 \x0304rood\x03 \x02"vet"\r\n')
		self.irc.send(b':flash!u@h PRIVMSG #paper :hal')
		time.sleep(0.2)
		self.irc.send(b'f https://example.org/x\r\n')
		line = mc.wait('caf', start=start)
		self.assertEqual(json.loads(line[len('tellraw @a '):]), ['[IRC] ', '<flash> ', 'café rood "vet"'])
		link = json.loads(mc.wait('half', start=start)[len('tellraw @a '):])[-1]
		self.assertEqual(link['click_event']['url'], 'https://example.org/x')
		self.assertEqual(len(self.mc['neo'].lines), neo)

	def test_commands_second_channel(self):
		start = len(self.irc.lines)
		self.irc.say('other', '#neo', '?version')
		self.irc.wait('PRIVMSG #neo :neo is currently running: neo-1.0', start=start)
		self.irc.say('other', '#neo', '?players')
		self.irc.wait('PRIVMSG #neo :Steve', start=start)

	def test_whitelist(self):
		start, neo, paper = len(self.irc.lines), self.mc['neo'], self.mc['paper']
		for nick in ('op', 'other'):
			self.irc.say(nick, '#neo', '?whitelist add Fout')
		self.irc.say('flash', '#paper', '?whitelist add Fout')
		self.irc.say('flash', '#neo', '?whitelist add Bad;name')
		self.irc.wait('Invalid player name', start=start)
		self.irc.say('flash', '#neo', '?whitelist ADD Alex')
		self.irc.wait('PRIVMSG #neo :done: whitelist add Alex', start=start)
		self.irc.say('flash', '#neo', '?whitelist remove Alex')
		self.irc.wait('PRIVMSG #neo :done: whitelist remove Alex', start=start)
		self.irc.say('flash', '#neo', '?whitelist list')
		self.irc.wait('PRIVMSG #neo :done: whitelist list', start=start)
		self.irc.say('op', '#paper', '?whitelist add Alex')
		self.irc.wait('PRIVMSG #paper :done: whitelist add Alex', start=start)
		self.assertFalse([l for l in neo.lines + paper.lines if 'Fout' in l])

	def test_shared_channel(self):
		start, neo = len(self.irc.lines), self.mc['neo']
		self.irc.say('flash', '#shared', '?whitelist add Kaal')
		self.irc.say('flash', '#shared', '?restart 0')
		self.irc.say('flash', '#shared', 'otherbot: ?whitelist add Ander')
		self.irc.say('flash', '#shared', 'otherbot: ?restart 0')
		self.irc.say('other', '#shared', 'bot: ?whitelist add Fout')
		self.irc.say('flash', '#shared', 'Bot: ?whitelist add Goed')
		self.irc.wait('PRIVMSG #shared :done: whitelist add Goed', start=start)
		self.irc.say('flash', '#shared', 'bot, ?restart 100')
		self.irc.wait('Restarting neo in 100 seconds', start=start)
		self.irc.say('flash', '#shared', '?restart cancel')
		self.irc.say('flash', '#shared', 'bot: ?restart cancel')
		self.irc.wait('Restart: Cancelled', start=start)
		self.irc.say('other', '#shared', '?version')
		self.irc.wait('PRIVMSG #shared :neo is currently running', start=start)
		self.irc.say('flash', '#shared', 'bot: hallo')
		neo.wait('bot: hallo')
		self.assertFalse([l for l in neo.lines if 'Kaal' in l or 'Ander' in l or 'Fout' in l or l == 'stop'])

	def test_z_account_logout_and_nick(self):
		start = len(self.irc.lines)
		self.irc.send(':flash!u@h NICK Flash')
		self.irc.say('Flash', '#neo', '?whitelist add Een')
		self.irc.wait('done: whitelist add Een', start=start)
		self.irc.send(':Flash!u@h ACCOUNT *')
		self.irc.say('Flash', '#neo', '?whitelist add Twee')
		self.irc.say('Flash', '#neo', '?version')
		self.irc.wait('is currently running', start=start)
		self.assertFalse([l for l in self.mc['neo'].lines if 'Twee' in l])
		self.irc.send(':Flash!u@h ACCOUNT FlashAcc')
		self.irc.send(':Flash!u@h NICK flash')

	def test_restart(self):
		start, mc = len(self.irc.lines), self.mc['paper']
		self.irc.say('flash', '#paper', '?restart 0')
		self.irc.say('op', '#paper', '?restart later')
		self.irc.wait('Restart: Use ?restart', start=start)
		self.irc.say('op', '#paper', '?restart 2')
		self.irc.wait('Restarting paper in 2 seconds', start=start)
		self.irc.say('op', '#paper', '?restart')
		self.irc.wait('already restarting', start=start)
		self.irc.say('op', '#paper', '?restart cancel')
		self.irc.wait('Restart: Cancelled', start=start)
		time.sleep(2.2)
		self.assertNotIn('stop', mc.lines)
		self.irc.say('op', '#paper', '?restart')
		mc.wait('will restart in 1 second')
		self.irc.wait('Stopping paper', start=start)
		mc.wait('stop')
		self.irc.wait('paper is back online', timeout=40, start=start)
		self.assertNotIn('stop', self.mc['neo'].lines)

if __name__ == '__main__':
	unittest.main()
