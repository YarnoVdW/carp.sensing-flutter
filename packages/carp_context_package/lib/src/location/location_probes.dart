/*
 * Copyright 2018 Copenhagen Center for Health Technology (CACHET) at the
 * Technical University of Denmark (DTU).
 * Use of this source code is governed by a MIT-style license that can be
 * found in the LICENSE file.
 */

part of '../../carp_context_package.dart';

/// Collects streaming location information from the underlying OS's location API.
/// Is a [StreamProbe] that generates a [Location] data point every time
/// location is changed.
class LocationProbe extends StreamProbe {
  @override
  LocationServiceManager get deviceManager =>
      super.deviceManager as LocationServiceManager;

  @override
  Stream<Measurement> get stream => deviceManager.manager.onLocationChanged
      .map((location) => Measurement.fromData(location));
}

/// A probe that collects location data from the underlying OS's location API.
///
/// This probe can be configured to collect location data continuously (default)
/// or only once using a [LocationSamplingConfiguration].
/// If the configuration is set to collect location data only once, the probe
/// will automatically stop after collecting one location.
class ConfigurableLocationProbe extends Probe {
  LocationSamplingConfiguration? _configuration;
  StreamSubscription<void>? _subscription;
  StreamSubscription<Measurement>? _legacySubscription;

  bool get oneTimeSampling => _configuration?.once ?? false;
  LocationImplementation get implementation =>
      _configuration?.implementation ?? LocationImplementation.transistorsoft;
  bool get useTransistorsoft => implementation != LocationImplementation.legacy;
  bool get useLegacy => implementation != LocationImplementation.transistorsoft;
  LocationService? get settings => deviceManager.configuration;

  @override
  LocationServiceManager get deviceManager =>
      super.deviceManager as LocationServiceManager;

  @override
  bool onInitialize() {
    if (samplingConfiguration is LocationSamplingConfiguration) {
      _configuration = samplingConfiguration as LocationSamplingConfiguration;
    }

    return super.onInitialize();
  }

  Future<bg.State>? _backgroundReady;
  Future<void>? _draining;
  bool _drainRequested = false;
  static const int _drainPageSize = 500;

  Future<void> _readyBackgroundLocation() async {
    final interval = settings?.interval;
    await bg.BackgroundGeolocation.registerHeadlessTask(
        backgroundLocationHeadlessTask);
    await (_backgroundReady ??= bg.BackgroundGeolocation.ready(
      bg.Config(
        app: bg.AppConfig(
          stopOnTerminate: false,
          startOnBoot: true,
          enableHeadless: true,
          heartbeatInterval: 60,
          notification: bg.Notification(
            title: settings?.notificationTitle ?? 'Location Service',
            text: settings?.notificationMessage ??
                'Location service is running in the background',
            sticky: true,
          ),
        ),
        persistence: const bg.PersistenceConfig(
          maxDaysToPersist: 5,
          persistMode: bg.PersistMode.location,
          disableProviderChangeRecord: true,
        ),
        logger: const bg.LoggerConfig(
          debug: false,
          logLevel: bg.LogLevel.verbose,
        ),
        activity: const bg.ActivityConfig(
          activityRecognitionInterval: 0,
          disableStopDetection: false,
          stopOnStationary: false,
        ),
        geolocation: bg.GeoConfig(
          distanceFilter: 0,
          locationUpdateInterval: interval?.inMilliseconds ?? 0,
          fastestLocationUpdateInterval: 10000,
          deferTime: 0,
          disableElasticity: true,
          useSignificantChangesOnly: false,
          allowIdenticalLocations: true,
          desiredAccuracy: bg.DesiredAccuracy.high,
          filter: const bg.LocationFilter(
              policy: bg.LocationFilterPolicy.passThrough),
        ),
      ),
    ));
  }

  Stream<void> _backgroundEvents() {
    late StreamController<void> controller;
    void onLocation(bg.Location _) => controller.add(null);
    Future<void> onHeartbeat(bg.HeartbeatEvent _) async {
      await _recordHeartbeatLocation();
      controller.add(null);
    }

    controller = StreamController<void>(
      onListen: () {
        bg.BackgroundGeolocation.onLocation(onLocation);
        bg.BackgroundGeolocation.onHeartbeat(onHeartbeat);
      },
      onCancel: () {
        bg.BackgroundGeolocation.removeListener(onLocation);
        bg.BackgroundGeolocation.removeListener(onHeartbeat);
      },
    );
    return controller.stream;
  }

  Future<void> _drainStoredLocations() {
    _drainRequested = true;
    return _draining ??= _drain();
  }

  Future<void> _drain() async {
    try {
      while (_drainRequested) {
        _drainRequested = false;
        var skipped = 0;
        try {
          List<dynamic> records;
          do {
            records = await bg.BackgroundGeolocation.getLocations(
                bg.LocationQuery(
                    limit: _drainPageSize,
                    offset: skipped,
                    order: bg.LocationQuery.ORDER_ASC));
            for (final record in records) {
              final location = bg.Location(record);
              if (await _destroyStoredLocation(location.uuid)) {
                addMeasurement(_toMeasurement(location));
              } else {
                skipped++;
              }
            }
          } while (records.length == _drainPageSize);
        } catch (error) {
          warning('$runtimeType - Error reading stored locations - $error');
        }
      }
    } finally {
      _draining = null;
    }
  }

  Future<bool> _destroyStoredLocation(String uuid) async {
    try {
      return await bg.BackgroundGeolocation.destroyLocation(uuid);
    } catch (error) {
      warning('$runtimeType - Error deleting stored location $uuid - $error');
      return false;
    }
  }

  Measurement _toMeasurement(bg.Location location) {
    final data = _toLocation(location);
    return Measurement.fromData(data, data.time?.microsecondsSinceEpoch);
  }

  Location _toLocation(bg.Location location) {
    double? valid(double value) => value >= 0 ? value : null;
    final coords = location.coords;
    return Location(
      latitude: coords.latitude,
      longitude: coords.longitude,
      altitude: coords.altitude,
      accuracy: valid(coords.accuracy),
      verticalAccuracy: valid(coords.altitudeAccuracy),
      speed: valid(coords.speed),
      speedAccuracy: valid(coords.speedAccuracy),
      heading: valid(coords.heading),
      headingAccuracy: valid(coords.headingAccuracy),
      time: DateTime.tryParse('${location.timestamp}'),
      isMock: location.mock,
      source: 'transistorsoft',
    );
  }

  @override
  Future<bool> onStart() async {
    if (await requestPermissions()) {
      await Future.wait([
        if (useTransistorsoft) _startTransistorsoft(),
        if (useLegacy) _startLegacy(),
      ]);
      if (oneTimeSampling) {
        Future.delayed(const Duration(seconds: 5), () => stop());
      }
    }
    return true;
  }

  Future<void> _startTransistorsoft() async {
    await _readyBackgroundLocation();
    // if this is a one-time sampling, just get the location once and return
    if (oneTimeSampling) {
      try {
        final location = await bg.BackgroundGeolocation.getCurrentPosition(
            samples: 1, persist: false);
        addMeasurement(_toMeasurement(location));
      } catch (error) {
        warning('$runtimeType - Error getting location - $error');
        addError('$runtimeType - Error getting location: $error');
      }
    } else {
      _subscription = _backgroundEvents().listen(
        (_) => _drainStoredLocations(),
        onError: (Object error) => addError(error),
      );

      var state = await bg.BackgroundGeolocation.state;
      if (!state.enabled) state = await bg.BackgroundGeolocation.start();
      if (state.isMoving != true) {
        await bg.BackgroundGeolocation.changePace(true);
      }

      unawaited(_drainStoredLocations());
    }
  }

  Future<void> _startLegacy() async {
    if (oneTimeSampling) {
      try {
        final location = await deviceManager.manager.getLocation();
        addMeasurement(Measurement.fromData(location));
      } catch (error) {
        warning('$runtimeType - Error getting location - $error');
        addError('$runtimeType - Error getting location: $error');
      }
    } else {
      var stream = deviceManager.manager.onLocationChanged
          .map((location) => Measurement.fromData(location));

      _legacySubscription = stream.listen(
        (measurement) => addMeasurement(measurement),
        onError: (Object error) => addError(error),
      );
    }
  }

  @override
  Future<bool> onStop() async {
    await _subscription?.cancel();
    await _legacySubscription?.cancel();
    if (useTransistorsoft && !oneTimeSampling) {
      await bg.BackgroundGeolocation.stop();
    }
    return true;
  }

  @override
  Future<bool> onRestart() async {
    await _subscription?.cancel();
    await _legacySubscription?.cancel();
    return true;
  }

  @override
  Future<void> onDispose() async {
    await _subscription?.cancel();
    await _legacySubscription?.cancel();
    if (useTransistorsoft && !oneTimeSampling) {
      await bg.BackgroundGeolocation.stop();
    }
  }
}

@pragma('vm:entry-point')
Future<void> backgroundLocationHeadlessTask(bg.HeadlessEvent event) async {
  if (event.name == bg.Event.HEARTBEAT) await _recordHeartbeatLocation();
}

Future<void> _recordHeartbeatLocation() async {
  int? taskId;
  try {
    await bg.BackgroundGeolocation.getCurrentPosition(
        samples: 1, persist: true);
    taskId = await bg.BackgroundGeolocation.startBackgroundTask();
    await Future<void>.delayed(const Duration(seconds: 45));
  } catch (error) {
    warning('Background location - Error getting heartbeat location - $error');
  } finally {
    if (taskId != null) {
      await bg.BackgroundGeolocation.stopBackgroundTask(taskId);
    }
  }
}
