# -*- coding: utf-8 -*-

# RelayBot - Simple Relay Service, modules/minecraft/logprotocol.py
#
# Copyright (C) 2023 Matthew Beeching
#
# This file is part of RelayBot.
#
# RelayBot is free software: you can redistribute it and/or modify
# it under the terms of the GNU General Public License as published by
# the Free Software Foundation, either version 3 of the License, or
# (at your option) any later version.
#
# RelayBot is distributed in the hope that it will be useful,
# but WITHOUT ANY WARRANTY; without even the implied warranty of
# MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
# GNU General Public License for more details.
#
# You should have received a copy of the GNU General Public License
# along with RelayBot.  If not, see <http://www.gnu.org/licenses/>.

import core.logging as _logging
import asyncio, os, re

from modules.minecraft.loghandler import LogHandler

log = _logging.log.getChild(__name__)

clients = {}

# Seconds between checks for new lines, and before retrying after an error
polldelay = 0.5
retrydelay = 30

class MCLogReader:
	def __init__(self, loop, config, module, handler):
		global clients
		self.loop = loop
		self.config = config
		self.module = module
		self.handler = handler
		self.path = config['logreader']['file']
		self.log = log.getChildObj(self.config['name'])

		self.file = None
		self.buf = b''

		self.logre = re.compile(r'^\[(?P<time>[^\]]+)\] \[(?P<thread>[^\]]+?)(?: #[0-9]+)?/(?P<level>[A-Z]+)\]: (?P<message>[^\r\n]+)$')

		clients[self.config['name']] = self
		self.task = loop.create_task(self._run())

	async def _run(self):
		# Only relay what is logged from now on. If the log does not exist yet
		# then everything in it will be new.
		atend = os.path.exists(self.path)

		while True:
			try:
				if self.file is None:
					self._open(atend)
					atend = False
				if not self._read():
					if self._rotated():
						# Lines may have been added just before the rotation
						while self._read():
							pass
						self.log.info('Log file has been replaced, reopening it')
						self._close()
						continue
					await asyncio.sleep(polldelay)
				else:
					await asyncio.sleep(0)
			except FileNotFoundError:
				await asyncio.sleep(polldelay)
			except OSError as e:
				self.log.warning('Unable to read log file ' + self.path + ': ' + str(e))
				self.log.info('Retrying in ' + str(retrydelay) + ' seconds')
				self._close()
				await asyncio.sleep(retrydelay)

	def _open(self, atend):
		self.file = open(self.path, 'rb')
		self.buf = b''
		if atend:
			self.file.seek(0, os.SEEK_END)
		self.log.info('Reading log file ' + self.path)

	def _close(self):
		if self.file is not None:
			self.file.close()
			self.file = None

	def _rotated(self):
		# Minecraft renames the log and starts a new one when it starts. While it
		# does that the file can be missing, keep the old one open until then.
		try:
			new = os.stat(self.path)
		except FileNotFoundError:
			return False
		cur = os.fstat(self.file.fileno())
		return (new.st_dev, new.st_ino) != (cur.st_dev, cur.st_ino) or new.st_size < self.file.tell()

	def _read(self):
		data = self.file.read(65536)
		if not data:
			return False

		# Data can end halfway through a line, keep the remainder for next time
		lines = (self.buf + data).split(b'\n')
		self.buf = lines.pop()
		for line in lines:
			line = line.decode('utf-8', 'replace').rstrip('\r')
			if len(line) > 0:
				self._handle_line(line)
		return True

	def _handle_line(self, line):
		self.log.protocol('Received Log message: ' + line)
		match = self.logre.match(line)
		if not match:
			self.log.debug('Unable to parse Log message')
			return
		msg = match.groupdict()
		self.log.protocol('Parsed Log message: ' + str(msg))
		try:
			self.handler.handle_msg(msg)
		except Exception as e:
			self.log.error('Error handling Log message: ' + str(e))

	def shutdown(self, loop):
		self.log.info('Shutting down Log Reader for file ' + self.path)
		self.task.cancel()
		self._close()

	def handle_event(self, loop, module, sender, protocol, event, data):
		self.handler.handle_event(loop, module, sender, protocol, event, data)

def createclient(loop, conf, module):
	log.info('Creating Log Reader ' + conf['name'] + ' reading from ' + conf['logreader']['file'])
	MCLogReader(loop, conf, module, LogHandler(loop, conf, module, 'log'))
