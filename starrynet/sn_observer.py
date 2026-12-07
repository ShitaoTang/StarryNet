#encoding: utf-8
import os
import datetime
import glob
import numpy as np
from sgp4.api import Satrec, WGS84
from skyfield.api import load, wgs84, EarthSatellite


def _bound_gsl(antenna_elevation, altitude):
    a = 6371 * np.cos(np.radians(90 + antenna_elevation))
    return a + np.sqrt(np.square(a) + np.square(altitude) + 2 * altitude * 6371)

def _gsl_least_delay(topo_t_shell, gs_cbf, antenna_num, antenna_elevation, shell_lst, delay_multiplier=1.0):
    gsls_t_shell = [] # [[[ [gsl] for every gs] for every ts] for every shell]
    for shell_id, (name_lst, sat_cbf_t, sat_lla_t, isls_t) in enumerate(topo_t_shell):
        altitude = shell_lst[shell_id]['altitude']
        bound_dist = _bound_gsl(antenna_elevation, altitude)
        gsls_t = []
        for sat_cbf in sat_cbf_t:
            # (gs_num) op (sat_num) -> (gs_num, sat_num)
            dx = np.subtract.outer(gs_cbf[..., 0], sat_cbf[..., 0])
            dy = np.subtract.outer(gs_cbf[..., 1], sat_cbf[..., 1])
            dz = np.subtract.outer(gs_cbf[..., 2], sat_cbf[..., 2])
            dist = np.sqrt(np.square(dx) + np.square(dy) + np.square(dz))
            gsls = []
            for gs_dist in dist:
                gs_dist = gs_dist.flatten()
                bound_mask = gs_dist < bound_dist
                sat_indices = np.arange(len(gs_dist))[bound_mask]
                gs_dist = gs_dist[bound_mask]
                sorted_sat = gs_dist.argsort()
                gsls.append([
                    # (sat_id, delay in ms)
                    (name_lst[sat_indices[sat]],
                    gs_dist[sat] / 299792.458 * 1000 * delay_multiplier)
                    for sat in sorted_sat[:antenna_num]
                ])
            gsls_t.append(gsls)
        gsls_t_shell.append(gsls_t)
    
    # merge different shell
    # [[gsls for every shell] for every gs] for every t]
    gsls_t = [
        [list() for gid in range(len(gs_cbf))] for t in range(len(gsls_t_shell[0]))
    ]
    for t, gsls in enumerate(gsls_t):
        for gid, gsl_lst in enumerate(gsls):
            # A real ground station locks onto whichever
            # satellites are closest, whichever shell.
            candidates = []
            for shell_id in range(len(gsls_t_shell)):
                candidates.extend(gsls_t_shell[shell_id][t][gid])
            candidates.sort(key=lambda item: item[1])
            gsl_lst.extend(candidates[:antenna_num])
    return gsls_t

def to_cbf(lat_long):# the xyz coordinate system.
    lat_long = np.array(lat_long)
    if lat_long.size == 0:
        return np.empty((0, 3))
    radius = 6371
    if lat_long.shape[-1] > 2:
        radius += lat_long[..., 2]
    theta_mat = np.radians(lat_long[..., 0])
    phi_mat = np.radians(lat_long[..., 1])
    z_mat = radius * np.sin(theta_mat)
    rho_mat = radius * np.cos(theta_mat)
    x_mat = rho_mat * np.cos(phi_mat)
    y_mat = rho_mat * np.sin(phi_mat)
    return np.stack((x_mat, y_mat, z_mat), -1)

def _sat_name(shell_id, orbit_id, sat_id):
    return f'SH{shell_id+1}O{orbit_id+1}S{sat_id+1}'

def _gs_name(gid):
    return f'GS{gid}'

def _isl_grid(sat_cbf_t, shell_id, orbit_num, sat_num, delay_multiplier=1.0):
    # [[ [isl] for every satellite] for every t]
    isls_lst_t = []

    sat_cbf_t = sat_cbf_t.reshape(-1, orbit_num, sat_num, 3)
    down_cbf_t = np.roll(sat_cbf_t, -1, 2)
    right_cbf_t = np.roll(sat_cbf_t, -1, 1)
    delay_down_t = np.sqrt(np.sum(np.square(sat_cbf_t - down_cbf_t), -1)) / (
        299792.458) * 1000 * delay_multiplier  # ms
    delay_right_t = np.sqrt(np.sum(np.square(sat_cbf_t - right_cbf_t), -1)) / (
        299792.458) * 1000 * delay_multiplier  # ms
    for delay_down, delay_right in zip(delay_down_t, delay_right_t):
        isls_lst = []
        for oid in range(orbit_num):
            for sid in range(sat_num):
                # down isl
                down_oid = oid
                down_sid = sid + 1 if sid + 1 < sat_num else 0
                # right isl
                right_oid = oid + 1 if oid + 1 < orbit_num else 0
                right_sid = sid

                isls = []
                # to avoid duplication at small scale
                if sat_num > 2 or (sat_num == 2 and sid == 0):
                    # (sat_name, delay in ms)
                    isls.append((_sat_name(shell_id, down_oid, down_sid), delay_down[oid, sid]))
                if orbit_num > 2 or (orbit_num == 2 and oid == 0):
                    isls.append((_sat_name(shell_id, right_oid, right_sid), delay_right[oid, sid]))
                isls_lst.append(isls)
        isls_lst_t.append(isls_lst)
    return isls_lst_t

def _topo_walker_delta(dir, duration, step, shell_lst, *,
                       start_time: datetime.datetime, delay_multiplier=1.0):
    ts_total = len(range(0, duration, step))
    topo_t_shell = []
    ts = load.timescale()
    since = datetime.datetime(1949, 12, 31, tzinfo=datetime.timezone.utc)
    epoch = (start_time - since).total_seconds() / 86400
    GM = 3.9860044e14
    R = 6371393
    t_ts = ts.from_datetimes([start_time + datetime.timedelta(seconds=i * step)
                             for i in range(ts_total)])
    for i, shell in enumerate(shell_lst):
        inclination = shell['inclination'] * 2 * np.pi / 360
        altitude = shell['altitude'] * 1000
        mean_motion = np.sqrt(GM / (R + altitude)**3) * 60
        orbit_number, sat_number = shell['orbit'], shell['sat']
        F = shell.get('phase_shift', shell.get('Phase shift', 0))
        if orbit_number <= 0 or sat_number <= 0 or not 0 <= F < orbit_number:
            raise ValueError('Orbit/satellite counts must be positive and 0 <= Phase shift < Orbits')
        num_of_sat = orbit_number * sat_number

        sat_lla_t = np.zeros((ts_total, orbit_number * sat_number, 3))
        for oid in range(orbit_number):
            raan = oid / orbit_number * 2 * np.pi
            for sid in range(sat_number):
                mean_anomaly = (sid * 360 / sat_number + oid * 360 * F /
                                num_of_sat) % 360 * 2 * np.pi / 360
                satrec = Satrec()
                satrec.sgp4init(
                    WGS84,  # gravity model
                    'i',  # 'a' = old AFSPC mode, 'i' = improved mode
                    oid * sat_number + sid,  # satnum: Satellite number
                    epoch,  # epoch: days since 1949 December 31 00:00 UT
                    2.8098e-05,  # bstar: drag coefficient (/earth radii)
                    6.969196665e-13,  # ndot: ballistic coefficient (revs/day)
                    0.0,  # nddot: second derivative of mean motion (revs/day^3)
                    0.001,  # ecco: eccentricity
                    0.0,  # argpo: argument of perigee (radians)
                    inclination,  # inclo: inclination (radians)
                    mean_anomaly,  # mo: mean anomaly (radians)
                    mean_motion,  # no_kozai: mean motion (radians/minute)
                    raan,  # nodeo: right ascension of ascending node (radians)
                )
                sat = EarthSatellite.from_satrec(satrec, ts)
                geocentric = sat.at(t_ts)
                subpoint = wgs84.subpoint(geocentric)
                # list: [subpoint.latitude.degrees] [subpoint.longitude.degrees] [subpoint.elevation.km]
                for t in range(ts_total):
                    sat_lla_t[t, oid * sat_number + sid] = (subpoint.latitude.degrees[t],
                                                            subpoint.longitude.degrees[t],
                                                            subpoint.elevation.km[t])
        
        name_lst = [_sat_name(i, oid, sid)
                    for oid in range(orbit_number) for sid in range(sat_number)]
        pos_dir = os.path.join(dir, f'shell{i}', 'position')
        os.makedirs(pos_dir, exist_ok=True)
        for t, lla_lst in enumerate(sat_lla_t):
            f = open(os.path.join(pos_dir, '%d.txt' % (t + 1)), 'w')
            for name, lla in zip(name_lst, lla_lst):
                f.write('%s:%f,%f,%f\n' % (name, lla[0], lla[1], lla[2]))
            f.close()
        sat_cbf_t = to_cbf(sat_lla_t)
        isls_t = _isl_grid(sat_cbf_t, i, orbit_number, sat_number, delay_multiplier)

        topo_t_shell.append((name_lst, sat_cbf_t, sat_lla_t, isls_t))
    return topo_t_shell

def _topo_arbitrary(dir, duration, step, shell_lst, delay_multiplier=1.0):
    topo_t_shell = []
    slot_count = len(range(0, duration, step))
    for i, shell in enumerate(shell_lst):
        name_lst = []
        sat_cbf_t = []
        sat_lla_t = []
        isls_t = []
        if len(shell['timeslots']) < slot_count:
            raise ValueError('Arbitrary topology needs one timeslot per topology step')
        for t, slot in enumerate(shell['timeslots'][:slot_count]):
            sat_lla = []
            sat_names = []
            pos_dir = os.path.join(dir, f'shell{i}', 'position')
            os.makedirs(pos_dir, exist_ok=True)
            f = open(os.path.join(pos_dir, '%d.txt' % (t + 1)), 'w')
            for sid, node in enumerate(slot['position']):
                lla = (node['latitude'], node['longitude'], node['altitude'])
                sat_lla.append(lla)
                name = f'SH{i+1}SAT{sid+1}'
                f.write(name + (':%f,%f,%f\n' % lla))
                sat_names.append(name)
            f.close()
            if not sat_lla:
                raise ValueError('An arbitrary shell must contain at least one satellite')
            sat_lla_t.append(sat_lla)
            sat_cbf = to_cbf(sat_lla)   # np array, sat_num * 3
            sat_cbf_t.append(sat_cbf)

            if len(name_lst) == 0:
                name_lst = sat_names
            elif len(name_lst) != len(sat_names):
                raise RuntimeError("satellites change between slots!")

            isls = [list() for _ in range(len(name_lst))]
            edges = set()
            for link in slot['links']:
                sid1, sid2 = link['sat1'], link['sat2']
                if sid1 > sid2:
                    sid1, sid2 = sid2, sid1
                if not 0 <= sid1 < sid2 < len(name_lst):
                    raise ValueError('Invalid arbitrary satellite link')
                if (sid1, sid2) in edges:
                    raise ValueError('Duplicate arbitrary satellite link')
                edges.add((sid1, sid2))
                delay = np.linalg.norm(sat_cbf[sid1] - sat_cbf[sid2]) / 299792.458 * 1000 * delay_multiplier
                isls[sid1].append((name_lst[sid2], delay))
            isls_t.append(isls)
        topo_t_shell.append((name_lst, np.array(sat_cbf_t), np.array(sat_lla_t), isls_t))
    return topo_t_shell

def load_pos(path):
    f = open(path, 'r')
    lla_dict = {}
    for line in f:
        toks = line.strip().split(':')
        lla = tuple(map(float, toks[1].split(',')))
        lla_dict[toks[0]] = lla
    f.close()
    return lla_dict

def load_links_dict(path):
    f = open(path, 'r')
    links_dict = {}
    for line in f:
        toks = line.strip().split(':')
        link_lst = []
        for isl in toks[1].split():
            link_lst.append(isl.split(','))
        links_dict[toks[0]] = link_lst
    f.close()
    return links_dict

#TODO: More ISL styles
topo_styles = {
    'Grid': _topo_walker_delta,
    'Arbitrary': _topo_arbitrary,
}

class Observer:
    """Observer class for managing topology computation and updates"""
    
    def __init__(self, configuration_file_path, gs_lat_long, antenna_number, antenna_elevation):
        """Initialize Observer with configuration
        
        Args:
            configuration_file_path: Path to configuration file
            gs_lat_long: Ground station coordinates
            antenna_number: Number of antennas
            antenna_elevation: Antenna elevation angle
        """
        import os
        from .sn_utils import sn_load_file
        
        sn_args = sn_load_file(configuration_file_path)
        self.shell_lst = sn_args.shell_lst
        self.link_style = sn_args.link_style
        self.link_policy = sn_args.link_policy
        self.step = sn_args.step
        self.duration = sn_args.duration
        self.dynamic_topology = sn_args.dynamic_topology
        self.start_time = sn_args.start_time
        self.delay_multiplier = sn_args.delay_multiplier
        self.gs_lat_long = gs_lat_long
        self.antenna_number = antenna_number
        self.antenna_elevation = antenna_elevation
        self.configuration_dir = os.path.dirname(os.path.abspath(configuration_file_path))
        self.experiment_name = sn_args.cons_name + '-' + sn_args.link_style + '-' + sn_args.link_policy
        self.data_dir = os.path.join(self.configuration_dir, self.experiment_name)
        
        
    def compute_topology(self, gs_links):
        """Compute topology and generate updates
        
        Returns:
            dict: Topology data and updates
        """
        duration = self.duration if self.dynamic_topology else self.step
        if self.link_style == 'Grid':
            sat_t_shell = _topo_walker_delta(self.data_dir, duration, self.step,
                                            self.shell_lst, start_time=self.start_time,
                                            delay_multiplier=self.delay_multiplier)
        elif self.link_style == 'Arbitrary':
            sat_t_shell = _topo_arbitrary(self.data_dir, duration, self.step,
                                         self.shell_lst, self.delay_multiplier)
        else:
            raise ValueError(f'Unsupported Satellite link style: {self.link_style}')
        if gs_links:
            gsls_t = gs_links
        else:
            gsls_t = gsl_styles[self.link_policy](
                sat_t_shell, to_cbf(self.gs_lat_long),
                self.antenna_number, self.antenna_elevation, self.shell_lst,
                self.delay_multiplier
        )
        
        return sat_t_shell, (
            list(_gs_name(i) for i in range(len(self.gs_lat_long))),
            to_cbf(self.gs_lat_long),
            gsls_t
        )

#TODO: More GSL styles
gsl_styles = {
    'LeastDelay':_gsl_least_delay,
}
