# -*- coding: utf-8 -*-

# RelayBot - Simple Relay Service, modules/minecraftrestart.py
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
import core.modules as _modules
import modules.irc.access as _access
import json

log = _logging.log.getChild(__name__)

configs = {}

# Moments (in seconds before the restart) at which players are warned
warnat = [600, 300, 120, 60, 30, 10, 5, 4, 3, 2, 1]
maxdelay = 3600
backtimeout = 900

moduleobj = None

def loadconfig(config, module):
	global configs
	global log
	global moduleobj

	moduleobj = module

	for relaycfg in config:
		if not 'name' in relaycfg.attrib:
			log.warning('Minecraft Restart config missing name attribute')
			continue
		if relaycfg.attrib['name'] in configs:
			log.warning('Duplicate Minecraft Restart config name: ' + relaycfg.attrib['name'])
			continue

		name = relaycfg.attrib['name']
		conf = {'name': name, 'irc': '', 'minecraft': '', 'channels': [], 'delay': 60, 'online': False, 'state': None, 'replyto': None, 'timers': []}

		irc = relaycfg.findall('./irc')
		if not irc:
			log.warning('Minecraft Restart ' + name + ' missing IRC configuration')
			continue
		if not 'name' in irc[0].attrib:
			log.warning('Minecraft Restart ' + name + ' IRC configuration missing name attribute')
			continue

		for chan in irc[0].findall('./channel'):
			if not 'name' in chan.attrib:
				log.warning('Minecraft Restart ' + name + ' IRC channel configuration missing name attribute')
				continue
			conf['channels'].append(chan.attrib['name'].lower())

		conf['irc'] = irc[0].attrib['name']
		conf['admins'] = _access.loadadmins(irc[0])

		mc = relaycfg.findall('./minecraft')
		if not mc:
			log.warning('Minecraft Restart ' + name + ' missing Minecraft configuration')
			continue
		if not 'name' in mc[0].attrib:
			log.warning('Minecraft Restart ' + name + ' Minecraft configuration missing name attribute')
			continue

		conf['minecraft'] = mc[0].attrib['name']
		if 'delay' in mc[0].attrib:
			delay = _parsedelay(mc[0].attrib['delay'])
			if delay is None:
				log.warning('Minecraft Restart ' + name + ' delay must be a number from 0 to ' + str(maxdelay) + ', using ' + str(conf['delay']))
			else:
				conf['delay'] = delay

		configs[name] = conf
		log.debug('Loaded config: ' + str(conf))
	return

def applyconfig(loop, module):
	global configs
	global log

	for name in configs:
		log.info('Creating Minecraft Restart ' + name)
	return

def shutdown(loop):
	global configs

	for name in configs:
		_canceltimers(configs[name])
	return

def handle_event(loop, module, sender, protocol, event, data):
	global configs

	if module.name == 'minecraft' and event in ['RCON_ONLINE', 'RCON_OFFLINE']:
		for name in configs:
			if configs[name]['minecraft'] == sender:
				_handle_rcon(loop, configs[name], event == 'RCON_ONLINE')
		return

	if module.name != 'irc' or event != 'CHANNEL_MESSAGE':
		return

	parts = data['message'].split()
	if len(parts) < 1 or parts[0] != '?restart' or not data['addressed']:
		return

	for name in configs:
		conf = configs[name]

		if conf['irc'] != sender:
			continue
		if len(conf['channels']) > 0 and not data['target'].lower() in conf['channels']:
			continue
		if not _access.isallowed(conf['admins'], data['source']):
			log.info('Ignoring ?restart from ' + data['source']['full'] + ' for ' + conf['minecraft'])
			continue

		_handle_command(loop, conf, data, parts[1:])

def _handle_command(loop, conf, data, params):
	conf['replyto'] = data['target']

	if len(params) > 0 and params[0].lower() == 'cancel':
		if conf['state'] != 'countdown':
			_reply(loop, conf, 'Restart: Nothing to cancel')
			return
		_canceltimers(conf)
		conf['state'] = None
		_tellplayers(loop, conf, 'The restart has been cancelled')
		_reply(loop, conf, 'Restart: Cancelled')
		return

	if conf['state'] is not None:
		_reply(loop, conf, 'Restart: ' + conf['minecraft'] + ' is already restarting' + (', use ?restart cancel to stop it' if conf['state'] == 'countdown' else ''))
		return

	delay = conf['delay']
	if len(params) > 0:
		delay = _parsedelay(params[0])
		if delay is None:
			_reply(loop, conf, 'Restart: Use ?restart [0-' + str(maxdelay) + ' seconds] or ?restart cancel')
			return

	if not conf['online']:
		_reply(loop, conf, 'Restart: ' + conf['minecraft'] + ' is not reachable right now')
		return

	log.info('Restart of ' + conf['minecraft'] + ' in ' + str(delay) + ' seconds requested by ' + data['source']['full'])
	conf['state'] = 'countdown'
	if delay > 0:
		_reply(loop, conf, 'Restart: Restarting ' + conf['minecraft'] + ' in ' + _duration(delay) + ', use ?restart cancel to stop it')
		_tellplayers(loop, conf, 'The server will restart in ' + _duration(delay))
	for left in warnat:
		if left < delay:
			conf['timers'].append(loop.call_later(delay - left, _tellplayers, loop, conf, 'The server will restart in ' + _duration(left)))
	conf['timers'].append(loop.call_later(delay, _stop, loop, conf))

def _stop(loop, conf):
	_canceltimers(conf)
	conf['state'] = 'stopping'
	_reply(loop, conf, 'Restart: Stopping ' + conf['minecraft'])

	# Minecraft saves the world and exits, whatever started it must start it again
	_sendrcon(loop, conf, 'stop')
	conf['timers'].append(loop.call_later(backtimeout, _notback, loop, conf))

def _notback(loop, conf):
	conf['timers'] = []
	conf['state'] = None
	_reply(loop, conf, 'Restart: ' + conf['minecraft'] + ' has not come back after ' + _duration(backtimeout))

def _handle_rcon(loop, conf, online):
	conf['online'] = online

	if online and conf['state'] == 'stopping':
		_canceltimers(conf)
		conf['state'] = None
		_reply(loop, conf, 'Restart: ' + conf['minecraft'] + ' is back online')
	elif not online and conf['state'] == 'countdown':
		_canceltimers(conf)
		conf['state'] = None
		_reply(loop, conf, 'Restart: Lost contact with ' + conf['minecraft'] + ', restart cancelled')

def _canceltimers(conf):
	for timer in conf['timers']:
		timer.cancel()
	conf['timers'] = []

def _parsedelay(text):
	if not text.isascii() or not text.isdigit() or len(text) > 4 or int(text) > maxdelay:
		return None
	return int(text)

def _duration(seconds):
	if seconds >= 60 and seconds % 60 == 0:
		return str(seconds // 60) + (' minute' if seconds == 60 else ' minutes')
	return str(seconds) + (' second' if seconds == 1 else ' seconds')

def _tellplayers(loop, conf, text):
	_sendrcon(loop, conf, 'tellraw @a ' + json.dumps({'text': '[Server] ' + text, 'color': 'yellow'}))

def _sendrcon(loop, conf, command):
	target = {'module': 'minecraft', 'name': conf['minecraft']}
	_modules.send_event_target(loop, target, moduleobj, conf['name'], 'restart', 'RCON_SENDCMD', {'command': command, 'callback': None})

def _reply(loop, conf, text):
	target = {'module': 'irc', 'name': conf['irc']}
	_modules.send_event_target(loop, target, moduleobj, conf['name'], 'restart', 'IRC_SENDCMD', {'command': 'PRIVMSG ' + conf['replyto'] + ' :' + text, 'callback': None})
